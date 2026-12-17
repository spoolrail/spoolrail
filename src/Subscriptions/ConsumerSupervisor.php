<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Subscriptions;

use Closure;
use Illuminate\Support\Facades\Log;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Spoolrail\Spoolrail\Support\ThrottledReporter;
use Throwable;

class ConsumerSupervisor
{
    private const float LOOP_PAUSE_SECONDS = 0.1;

    private const int TERMINATION_POLL_INTERVAL_SECONDS = 1;

    private const int SHUTDOWN_TIMEOUT_SECONDS = 10;

    private ?int $stopSignal = null;

    public function __construct(
        private StartConsumerProcess $startProcess,
        private TerminationSignal $terminationSignal,
        private ConsumerConfig $config,
        private ThrottledReporter $reporter,
    ) {}

    /**
     * @param  non-empty-list<string>  $subscriptionNames
     * @param  Closure(string): void  $writeOutput
     */
    public function supervise(array $subscriptionNames, Closure $writeOutput): bool
    {
        $processCount = $this->validateSupervisorConfig();

        if (! $this->runPreflight($subscriptionNames, $writeOutput)) {
            return false;
        }

        if ($this->stopSignal !== null) {
            return true;
        }

        $generation = $this->terminationSignal->current();
        $consumers = array_map(
            static fn (array $subscriptionNames): SupervisedConsumer => new SupervisedConsumer($subscriptionNames),
            $this->assignments($subscriptionNames, $processCount),
        );
        $nextTerminationPollAt = $this->now() + self::TERMINATION_POLL_INTERVAL_SECONDS;

        while ($this->stopSignal === null) {
            $now = $this->now();

            foreach ($consumers as $consumer) {
                $this->monitor($consumer, $writeOutput, $now);
            }

            if ($now >= $nextTerminationPollAt) {
                $this->checkForTermination($generation);
                $nextTerminationPollAt = $now + self::TERMINATION_POLL_INTERVAL_SECONDS;
            }

            $this->pause();
        }

        return $this->stopAll($this->activeProcesses($consumers), $this->stopSignal ?? SIGTERM);
    }

    public function stop(int $signal): void
    {
        $this->stopSignal ??= $signal;
    }

    private function validateSupervisorConfig(): int
    {
        $this->startProcess->ensureSupported();
        $processCount = $this->config->processes();
        $this->config->idleWaitMilliseconds();
        $this->config->exceptionCooldown();

        return $processCount;
    }

    /**
     * @param  non-empty-list<string>  $subscriptionNames
     * @param  Closure(string): void  $writeOutput
     */
    private function runPreflight(array $subscriptionNames, Closure $writeOutput): bool
    {
        $process = $this->startPreflightProcess($subscriptionNames, $writeOutput);

        if (! $process instanceof ConsumerProcess) {
            return false;
        }

        while ($process->isRunning()) {
            if ($this->stopSignal !== null) {
                return $this->stopAll([$process], $this->stopSignal);
            }

            $this->pause();
        }

        if ($this->stopSignal !== null || $process->succeeded()) {
            return true;
        }

        $this->reportUnreportedFailure('preflight', $process);

        return false;
    }

    /**
     * @param  non-empty-list<string>  $subscriptionNames
     * @param  Closure(string): void  $writeOutput
     */
    private function startPreflightProcess(array $subscriptionNames, Closure $writeOutput): ?ConsumerProcess
    {
        try {
            return $this->startProcess->preflight($subscriptionNames, $writeOutput);
        } catch (Throwable $exception) {
            $this->report(
                'preflight',
                hash('xxh128', implode(',', $subscriptionNames)),
                ThrottledReporter::rootCauseClass($exception),
                ConsumerException::consumerProcessCouldNotStart($subscriptionNames, $exception),
            );

            return null;
        }
    }

    /**
     * @param  non-empty-list<string>  $subscriptionNames
     * @return non-empty-list<non-empty-list<string>>
     */
    private function assignments(array $subscriptionNames, int $configuredProcessCount): array
    {
        $processCount = min($configuredProcessCount, count($subscriptionNames));
        $minimumSize = intdiv(count($subscriptionNames), $processCount);
        $largerAssignments = count($subscriptionNames) % $processCount;
        $assignments = [[$subscriptionNames[0]]];
        $assignmentIndex = 0;
        $assignmentSize = $minimumSize + ($largerAssignments > 0 ? 1 : 0);

        for ($index = 1, $count = count($subscriptionNames); $index < $count; $index++) {
            if (count($assignments[$assignmentIndex]) === $assignmentSize) {
                $assignmentIndex++;
                $assignmentSize = $minimumSize
                    + ($assignmentIndex < $largerAssignments ? 1 : 0);
                $assignments[$assignmentIndex] = [$subscriptionNames[$index]];

                continue;
            }

            $assignments[$assignmentIndex][] = $subscriptionNames[$index];
        }

        return array_values($assignments);
    }

    /** @param  Closure(string): void  $writeOutput */
    private function startWhenReady(
        SupervisedConsumer $consumer,
        Closure $writeOutput,
        float $now,
    ): void {
        if ($this->stopSignal !== null || ! $consumer->isReadyToStart($now)) {
            return;
        }

        try {
            $process = ($this->startProcess)($consumer->subscriptionNames, $writeOutput);
        } catch (Throwable $exception) {
            $this->report(
                'start',
                hash('xxh128', implode(',', $consumer->subscriptionNames)),
                ThrottledReporter::rootCauseClass($exception),
                ConsumerException::consumerProcessCouldNotStart(
                    $consumer->subscriptionNames,
                    $exception,
                ),
            );
            $consumer->markAsFailed($this->now());

            return;
        }

        $consumer->markAsStarted($process, $this->now());
    }

    /** @param  Closure(string): void  $writeOutput */
    private function monitor(
        SupervisedConsumer $consumer,
        Closure $writeOutput,
        float $now,
    ): void {
        $process = $consumer->process();

        if (! $process instanceof ConsumerProcess) {
            $this->startWhenReady($consumer, $writeOutput, $now);

            return;
        }

        if ($process->isRunning()) {
            $consumer->resetBackoffWhenStable($now);

            return;
        }

        $this->reportUnreportedFailure('exit', $process);
        $consumer->markAsFailed($this->now());
    }

    private function reportUnreportedFailure(string $category, ConsumerProcess $process): void
    {
        $exception = $process->unreportedFailure();

        if (! $exception instanceof ConsumerException) {
            return;
        }

        $this->report(
            $category,
            hash('xxh128', implode(',', $process->subscriptionNames)),
            hash('xxh128', $exception->getMessage()),
            $exception,
        );
    }

    private function checkForTermination(?string $generation): void
    {
        try {
            $current = $this->terminationSignal->current();
        } catch (Throwable $exception) {
            $this->report(
                'termination',
                'signal',
                ThrottledReporter::rootCauseClass($exception),
                $exception instanceof ConsumerException
                    ? $exception
                    : ConsumerException::terminationSignalCouldNotBeRead($exception),
            );

            return;
        }

        if ($current !== null && $current !== $generation) {
            $this->stop(SIGTERM);
        }
    }

    /**
     * @param  list<SupervisedConsumer>  $consumers
     * @return list<ConsumerProcess>
     */
    private function activeProcesses(array $consumers): array
    {
        $processes = [];

        foreach ($consumers as $consumer) {
            $process = $consumer->process();

            if ($process instanceof ConsumerProcess) {
                $processes[] = $process;
            }
        }

        return $processes;
    }

    /** @param  list<ConsumerProcess>  $processes */
    private function stopAll(array $processes, int $signal): bool
    {
        $this->signalAll($processes, $signal);
        $this->waitForProcessesToStop($processes);

        return ! $this->killRemaining($processes);
    }

    /** @param  list<ConsumerProcess>  $processes */
    private function signalAll(array $processes, int $signal): void
    {
        foreach ($processes as $process) {
            try {
                $process->signal($signal);
            } catch (Throwable $exception) {
                $this->logSignalFailure($process, $exception);
            }
        }
    }

    /** @param  list<ConsumerProcess>  $processes */
    private function waitForProcessesToStop(array $processes): void
    {
        $deadline = $this->now() + self::SHUTDOWN_TIMEOUT_SECONDS;

        while ($this->hasRunningProcess($processes) && $this->now() < $deadline) {
            $this->pause();
        }
    }

    /** @param  list<ConsumerProcess>  $processes */
    private function killRemaining(array $processes): bool
    {
        $forced = false;

        foreach ($processes as $process) {
            if (! $process->isRunning()) {
                continue;
            }

            $forced = true;
            $process->kill();
            $this->logForcedShutdown($process);
        }

        return $forced;
    }

    /** @param  list<ConsumerProcess>  $processes */
    private function hasRunningProcess(array $processes): bool
    {
        return array_any(
            $processes,
            static fn (ConsumerProcess $process): bool => $process->isRunning(),
        );
    }

    private function logForcedShutdown(ConsumerProcess $process): void
    {
        try {
            Log::warning('Spoolrail forcefully stopped an unresponsive consumer process.', [
                'subscriptions' => $process->subscriptionNames,
            ]);
        } catch (Throwable) {
            // Shutdown must complete even when secondary logging fails.
        }
    }

    private function logSignalFailure(
        ConsumerProcess $process,
        Throwable $exception,
    ): void {
        try {
            Log::warning('Spoolrail could not signal a consumer process during shutdown.', [
                'subscriptions' => $process->subscriptionNames,
                'exception' => $exception,
            ]);
        } catch (Throwable) {
            // Shutdown must continue to the forced cleanup deadline.
        }
    }

    private function report(
        string $category,
        string $scopeKey,
        string $causeKey,
        ConsumerException $exception,
    ): void {
        $this->reporter->reportException(
            "spoolrail:consumer:supervisor:$category:$scopeKey:$causeKey",
            $this->config->exceptionCooldown(),
            $exception,
        );
    }

    protected function now(): float
    {
        return hrtime(true) / 1_000_000_000;
    }

    protected function pause(): void
    {
        usleep((int) (self::LOOP_PAUSE_SECONDS * 1_000_000));
    }
}
