<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Console;

use Illuminate\Console\Command;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Spoolrail\Spoolrail\Console\Concerns\RendersSpoolrailErrors;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Spoolrail\Spoolrail\Subscriptions\ConsumerProcess;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionConsumer;
use Spoolrail\Spoolrail\Support\ThrottledReporter;
use Throwable;

class ConsumeCommand extends Command
{
    use RendersSpoolrailErrors;

    protected $signature = 'spoolrail:consume {subscriptions*} {--check}';

    protected $description = 'Consume Spoolrail subscriptions in one process';

    protected $hidden = true;

    public function handle(
        SubscriptionConsumer $consumer,
        ThrottledReporter $reporter,
        ExceptionHandler $exceptions,
    ): int {
        /** @var list<string> $subscriptionNames */
        $subscriptionNames = $this->argument('subscriptions');

        if ($subscriptionNames === []) {
            throw ConfigurationException::missingConsumerSubscriptions();
        }

        if ($this->option('check') === true) {
            return $this->check($consumer, $exceptions, $subscriptionNames);
        }

        $this->trap(
            fn (): array => [SIGINT, SIGTERM, SIGQUIT],
            function () use ($consumer): void {
                $consumer->stop();
            },
        );

        $parentPid = posix_getppid();

        try {
            $consumer->consume(
                $subscriptionNames,
                shouldContinue: static fn (): bool => posix_getppid() === $parentPid,
            );

            return self::SUCCESS;
        } catch (Throwable $exception) {
            $cause = $exception instanceof ConsumerException && $exception->getPrevious() instanceof Throwable
                ? $exception->getPrevious()
                : $exception;
            $consumerException = ConsumerException::consumerProcessFailed($subscriptionNames, $cause);
        }

        $reporter->report(
            $consumerException,
            per: implode(',', $subscriptionNames),
        );

        return ConsumerProcess::REPORTED_FAILURE_EXIT_CODE;
    }

    /**
     * @param  non-empty-list<string>  $subscriptionNames
     */
    private function check(
        SubscriptionConsumer $consumer,
        ExceptionHandler $exceptions,
        array $subscriptionNames,
    ): int {
        try {
            $consumer->ensureCanConsume($subscriptionNames);

            return self::SUCCESS;
        } catch (Throwable $exception) {
            if ($this->output->isVerbose()) {
                $this->reportAndRenderVerboseCheckError($exceptions, $exception);
            } else {
                $this->reportAndRenderSpoolrailError($exceptions, $exception);
            }

            return ConsumerProcess::REPORTED_FAILURE_EXIT_CODE;
        }
    }

    private function reportAndRenderVerboseCheckError(
        ExceptionHandler $exceptions,
        Throwable $exception,
    ): void {
        try {
            $exceptions->report($exception);
        } catch (Throwable) {
            // Reporting failures must not mask the rendered CLI error.
        }

        $exceptions->renderForConsole($this->output->getOutput(), $exception);
    }
}
