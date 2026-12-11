<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Console;

use Illuminate\Console\Command;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Spoolrail\Spoolrail\Subscriptions\ConsumerConfig;
use Spoolrail\Spoolrail\Subscriptions\ConsumerProcess;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionConsumer;
use Spoolrail\Spoolrail\Support\ThrottledReporter;
use Throwable;

class ConsumeCommand extends Command
{
    protected $signature = 'spoolrail:consume {subscriptions*}';

    protected $description = 'Consume Spoolrail subscriptions in one process';

    protected $hidden = true;

    public function handle(
        SubscriptionConsumer $consumer,
        ConsumerConfig $config,
        ThrottledReporter $reporter,
    ): int {
        /** @var list<string> $subscriptionNames */
        $subscriptionNames = $this->argument('subscriptions');

        if ($subscriptionNames === []) {
            throw ConfigurationException::missingConsumerSubscriptions();
        }

        $this->trap(
            fn (): array => [SIGINT, SIGTERM, SIGQUIT],
            function () use ($consumer): void {
                $consumer->stop();
            },
        );

        try {
            $consumer->consume($subscriptionNames);

            return self::SUCCESS;
        } catch (Throwable $exception) {
            $cause = $exception instanceof ConsumerException && $exception->getPrevious() instanceof Throwable
                ? $exception->getPrevious()
                : $exception;
            $consumerException = ConsumerException::consumerProcessFailed($subscriptionNames, $cause);
        }

        try {
            $cooldown = $config->exceptionCooldown();
        } catch (Throwable) {
            $cooldown = 0;
        }

        $subscriptionsHash = hash('xxh128', implode(',', $subscriptionNames));
        $rootCauseClass = ThrottledReporter::rootCauseClass($exception);

        $reporter->reportException(
            "spoolrail:consumer:process:$subscriptionsHash:$rootCauseClass",
            $cooldown,
            $consumerException,
        );

        return ConsumerProcess::REPORTED_FAILURE_EXIT_CODE;
    }
}
