<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Subscriptions;

use Illuminate\Contracts\Config\Repository as Config;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Contracts\Queue\Queue;
use Spoolrail\Spoolrail\Events\MessageConsumed;
use Spoolrail\Spoolrail\Events\MessageConsuming;
use Spoolrail\Spoolrail\Events\MessageConsumptionFailed;
use Spoolrail\Spoolrail\Exceptions\InvalidConfigException;
use Spoolrail\Spoolrail\Exceptions\QueueHandoffException;
use Spoolrail\Spoolrail\Jobs\HandleMessageJob;
use Spoolrail\Spoolrail\Jobs\HandlerQueuePolicy;
use Spoolrail\Spoolrail\Message;
use Throwable;

class QueueHandoff
{
    private const int MAX_ATTEMPT_LOCK_SECONDS = 60;

    public function __construct(
        private HandlerQueuePolicy $handlerQueuePolicy,
        private HandoffLockStore $locks,
        private Config $config,
        private ExceptionHandler $exceptions,
    ) {}

    public function ensureConfigured(): void
    {
        $this->locks->ensureConfigured($this->expiry());
    }

    public function push(Subscription $subscription, Message $message, Queue $queue): void
    {
        $expiry = $this->expiry();
        $lock = $this->locks->acquire(
            $this->handoffKey($subscription, $message),
            min($expiry, self::MAX_ATTEMPT_LOCK_SECONDS),
            $expiry,
            $subscription->name(),
            $message->id,
        );

        if (! $lock instanceof HandoffLock) {
            return;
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
        } finally {
            $this->release($lock);
        }
    }

    public function expiry(): int
    {
        $expiry = $this->config->get('spoolrail.handoff_idempotency.expiry', 600);

        if (! is_int($expiry) || $expiry < 1) {
            throw InvalidConfigException::invalidHandoffIdempotencyExpiry();
        }

        return $expiry;
    }

    private function complete(HandoffLock $lock, Subscription $subscription, Message $message): void
    {
        try {
            if ($lock->complete()) {
                return;
            }

            $this->report(QueueHandoffException::couldNotRetainCompletionLock($subscription->name(), $message->id));
        } catch (Throwable $exception) {
            $this->report(QueueHandoffException::couldNotRetainCompletionLock(
                $subscription->name(),
                $message->id,
                $exception,
            ));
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

    private function report(Throwable $exception): void
    {
        try {
            $this->exceptions->report($exception);
        } catch (Throwable) {
            // Bookkeeping failures must not prevent broker acknowledgment after queue handoff.
        }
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
