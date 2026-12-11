<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Subscriptions;

use Illuminate\Contracts\Config\Repository as Config;
use Illuminate\Contracts\Queue\Queue;
use Spoolrail\Spoolrail\Events\MessageConsumed;
use Spoolrail\Spoolrail\Events\MessageConsuming;
use Spoolrail\Spoolrail\Events\MessageConsumptionFailed;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Spoolrail\Spoolrail\Jobs\HandleMessageJob;
use Spoolrail\Spoolrail\Jobs\HandlerQueuePolicy;
use Spoolrail\Spoolrail\Message;
use Spoolrail\Spoolrail\Support\ConfigValue;
use Spoolrail\Spoolrail\Support\ThrottledReporter;
use Throwable;

class QueueHandoff
{
    private const int MAX_ATTEMPT_LOCK_SECONDS = 60;

    public function __construct(
        private HandlerQueuePolicy $handlerQueuePolicy,
        private HandoffLockStore $locks,
        private Config $config,
        private ConsumerConfig $consumerConfig,
        private ThrottledReporter $reporter,
    ) {}

    public function ensureConfigured(): void
    {
        $this->locks->ensureConfigured($this->expiry());
    }

    public function push(Subscription $subscription, Message $message, Queue $queue): HandoffOutcome
    {
        $expiry = $this->expiry();
        $lock = $this->locks->acquire(
            $this->handoffKey($subscription, $message),
            min($expiry, self::MAX_ATTEMPT_LOCK_SECONDS),
            $expiry,
            $subscription->name(),
            $message->id,
        );

        if ($lock instanceof HandoffOutcome) {
            return $lock;
        }

        try {
            $this->dispatch(new MessageConsuming($message));

            try {
                $this->pushJob($subscription, $message, $queue);
            } catch (Throwable $exception) {
                $this->dispatch(new MessageConsumptionFailed($message, $exception));

                throw $exception;
            }

            $this->complete($lock, $subscription, $message);
            $this->dispatch(new MessageConsumed($message));

            return HandoffOutcome::Queued;
        } finally {
            $this->release($lock);
        }
    }

    public function expiry(): int
    {
        $expiry = ConfigValue::parseInt(
            $this->config->get('spoolrail.handoff_idempotency.expiry', 600),
        );

        if ($expiry === null || $expiry < 1) {
            throw ConfigurationException::invalidHandoffIdempotencyExpiry();
        }

        return $expiry;
    }

    private function complete(HandoffLock $lock, Subscription $subscription, Message $message): void
    {
        try {
            if ($lock->complete()) {
                return;
            }

            $this->reportCompletionFailure(
                $subscription->name(),
                ConsumerException::couldNotRetainCompletionLock($subscription->name(), $message->id),
            );
        } catch (Throwable $exception) {
            $this->reportCompletionFailure(
                $subscription->name(),
                ConsumerException::couldNotRetainCompletionLock(
                    $subscription->name(),
                    $message->id,
                    $exception,
                ),
            );
        }
    }

    private function release(HandoffLock $lock): void
    {
        try {
            $lock->release();
        } catch (Throwable) {
            // Cleanup failures must not fail a completed handoff or mask an unwinding exception.
        }
    }

    private function reportCompletionFailure(string $subscription, ConsumerException $exception): void
    {
        try {
            $cooldown = $this->consumerConfig->exceptionCooldown();
        } catch (Throwable) {
            $cooldown = 0;
        }

        $rootCauseClass = ThrottledReporter::rootCauseClass($exception);

        $this->reporter->reportException(
            "spoolrail:consumer:handoff-completion:$subscription:$rootCauseClass",
            $cooldown,
            $exception,
        );
    }

    private function pushJob(Subscription $subscription, Message $message, Queue $queue): void
    {
        $job = new HandleMessageJob($message);

        $this->handlerQueuePolicy->apply($subscription->handlerClass(), $job);

        $queue->push($job, '', $subscription->queueName());
    }

    private function dispatch(object $event): void
    {
        try {
            event($event);
        } catch (Throwable) {
            // Observers must not enter queue handoff control flow.
        }
    }

    private function handoffKey(Subscription $subscription, Message $message): string
    {
        return 'spoolrail:handoff:'.hash('xxh128', "{$subscription->name()}:$message->id");
    }
}
