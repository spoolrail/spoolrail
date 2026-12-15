<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Outbox;

use Closure;
use Illuminate\Contracts\Config\Repository;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Support\Facades\Log;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\OutboxException;
use Spoolrail\Spoolrail\Support\ConfigValue;
use Symfony\Component\Process\Process;
use Throwable;

class OutboxDispatcher
{
    public const int REPORTED_FAILURE_EXIT_CODE = 70;

    private const int WORKER_POLL_PAUSE_MICROSECONDS = 10_000;

    private const int SHUTDOWN_TIMEOUT_SECONDS = 10;

    private ?int $stopSignal = null;

    public function __construct(
        private Repository $config,
        private PublishOutbox $publisher,
        private StartOutboxProcess $startProcess,
        private ExceptionHandler $exceptions,
        private OutboxLeaseStore $leases,
    ) {}

    /**
     * @param  Closure(string): void  $writeOutput
     */
    public function __invoke(Closure $writeOutput): bool
    {
        $concurrencyLimit = $this->concurrencyLimit();
        $this->validateExceptionCooldown();

        if ($this->stopSignal !== null || OutboxPublication::highestId() === null) {
            return true;
        }

        $lease = $this->leases->acquire();

        if (! $lease instanceof OutboxLease) {
            return true;
        }

        try {
            return $this->dispatchUnderLease($lease, $concurrencyLimit, $writeOutput);
        } finally {
            $lease->release();
        }
    }

    public function stop(int $signal): void
    {
        $this->stopSignal ??= $signal;
        $this->publisher->stop();
    }

    /**
     * @param  Closure(string): void  $writeOutput
     */
    private function dispatchUnderLease(
        OutboxLease $lease,
        int $concurrencyLimit,
        Closure $writeOutput,
    ): bool {
        if ($this->stopSignal !== null) {
            return true;
        }

        $highestPublicationId = OutboxPublication::highestId();

        if ($highestPublicationId === null) {
            return true;
        }

        $lanes = OutboxPublication::lanesThrough($highestPublicationId);

        if ($lanes === []) {
            return true;
        }

        if ($concurrencyLimit === 1) {
            return ($this->publisher)(
                OutboxAssignment::fromLanes($highestPublicationId, $lanes),
                fn (): bool => $this->shouldContinue($lease),
            );
        }

        $this->startProcess->ensureSupported();

        return $this->supervise(
            $lease,
            $this->assignLanes($highestPublicationId, $lanes, $concurrencyLimit),
            $writeOutput,
        );
    }

    /**
     * @param  non-empty-list<OutboxLane>  $lanes
     * @return non-empty-list<OutboxAssignment>
     */
    private function assignLanes(int $highestPublicationId, array $lanes, int $concurrencyLimit): array
    {
        usort(
            $lanes,
            static fn (OutboxLane $left, OutboxLane $right): int => $right->backlogSize <=> $left->backlogSize
                ?: $left->headId <=> $right->headId,
        );

        $workerCount = min($concurrencyLimit, count($lanes));
        $workerLanes = [];
        $workerLoads = [];

        foreach ($lanes as $lane) {
            if (count($workerLanes) < $workerCount) {
                $workerLanes[] = [$lane];
                $workerLoads[] = $lane->backlogSize;

                continue;
            }

            $workerIndex = 0;

            for ($candidateIndex = 1; $candidateIndex < $workerCount; $candidateIndex++) {
                if ($workerLoads[$candidateIndex] < $workerLoads[$workerIndex]) {
                    $workerIndex = $candidateIndex;
                }
            }

            $workerLanes[$workerIndex][] = $lane;
            $workerLoads[$workerIndex] += $lane->backlogSize;
        }

        return array_map(
            static fn (array $lanes): OutboxAssignment => OutboxAssignment::fromLanes($highestPublicationId, $lanes),
            $workerLanes,
        );
    }

    /**
     * @param  non-empty-list<OutboxAssignment>  $assignments
     * @param  Closure(string): void  $writeOutput
     */
    private function supervise(
        OutboxLease $lease,
        array $assignments,
        Closure $writeOutput,
    ): bool {
        [$workers, $startSucceeded] = $this->startWorkers($lease, $assignments, $writeOutput);
        $workersSucceeded = $this->waitForWorkers($lease, $workers);

        return $startSucceeded && $workersSucceeded;
    }

    /**
     * @param  non-empty-list<OutboxAssignment>  $assignments
     * @param  Closure(string): void  $writeOutput
     * @return array{list<Process>, bool}
     */
    private function startWorkers(
        OutboxLease $lease,
        array $assignments,
        Closure $writeOutput,
    ): array {
        $workers = [];
        $succeeded = true;

        foreach ($assignments as $assignment) {
            if (! $this->shouldContinue($lease)) {
                break;
            }

            try {
                $workers[] = ($this->startProcess)($assignment, $writeOutput);
            } catch (Throwable $exception) {
                $this->report(OutboxException::workerCouldNotStart($exception));
                $succeeded = false;
            }
        }

        return [$workers, $succeeded];
    }

    /**
     * @param  list<Process>  $workers
     */
    private function waitForWorkers(OutboxLease $lease, array $workers): bool
    {
        $succeeded = true;
        $running = $workers;
        $signaledWorkers = false;
        $shutdownDeadline = null;

        while ($running !== []) {
            $nextRunning = [];

            foreach ($running as $worker) {
                try {
                    if ($worker->isRunning()) {
                        $nextRunning[] = $worker;

                        continue;
                    }

                    $exitCode = $worker->getExitCode();

                    if ($exitCode !== 0) {
                        $succeeded = false;
                        $failure = $this->unreportedWorkerFailure($worker, $exitCode);

                        if ($failure instanceof OutboxException) {
                            $this->report($failure);
                        }
                    }
                } catch (Throwable $exception) {
                    $this->report($exception);
                    $succeeded = false;
                }
            }

            if ($nextRunning === []) {
                break;
            }

            $running = $nextRunning;

            if (! $signaledWorkers && ! $this->shouldContinue($lease)) {
                $this->signalWorkers($running, $this->stopSignal ?? SIGTERM);
                $signaledWorkers = true;
                $shutdownDeadline = $this->now() + min(self::SHUTDOWN_TIMEOUT_SECONDS, $lease->remainingSeconds());
            } elseif ($shutdownDeadline !== null && $this->now() >= $shutdownDeadline) {
                $this->killRemaining($running);
                $succeeded = false;

                break;
            }

            $this->pause();
        }

        return $succeeded;
    }

    private function shouldContinue(OutboxLease $lease): bool
    {
        if ($this->stopSignal !== null) {
            return false;
        }

        if (! $lease->renewIfDue()) {
            $this->stop(SIGTERM);
            $this->logLostLease();

            return false;
        }

        return true;
    }

    private function unreportedWorkerFailure(Process $worker, ?int $exitCode): ?OutboxException
    {
        if ($worker->hasBeenSignaled()) {
            if ($this->stopSignal !== null && $worker->getTermSignal() === $this->stopSignal) {
                return null;
            }

            return OutboxException::workerExitedUnexpectedly(
                "was terminated by signal [{$worker->getTermSignal()}]",
            );
        }

        if ($exitCode === self::REPORTED_FAILURE_EXIT_CODE) {
            return null;
        }

        return OutboxException::workerExitedUnexpectedly("exited with code [$exitCode]");
    }

    private function concurrencyLimit(): int
    {
        $concurrency = ConfigValue::parseInt(
            $this->config->get('spoolrail.outbox.concurrency', 1),
        );

        if ($concurrency === null || $concurrency < 1) {
            throw ConfigurationException::invalidOutboxConcurrency();
        }

        return $concurrency;
    }

    private function validateExceptionCooldown(): void
    {
        $cooldown = ConfigValue::parseInt(
            $this->config->get('spoolrail.outbox.exception_cooldown', 300),
        );

        if ($cooldown === null || $cooldown < 0) {
            throw ConfigurationException::invalidOutboxExceptionCooldown();
        }
    }

    private function report(Throwable $exception): void
    {
        try {
            $this->exceptions->report($exception);
        } catch (Throwable) {
            // Reporting must not interrupt sibling outbox workers.
        }
    }

    /**
     * @param  list<Process>  $workers
     */
    private function signalWorkers(array $workers, int $signal): void
    {
        foreach ($workers as $worker) {
            try {
                $worker->signal($signal);
            } catch (Throwable) {
                // A worker may finish between the running check and the signal.
            }
        }
    }

    /**
     * @param  list<Process>  $workers
     */
    private function killRemaining(array $workers): void
    {
        foreach ($workers as $worker) {
            try {
                $worker->stop(0, SIGKILL);
            } catch (Throwable) {
                // Continue terminating remaining workers before releasing the lease.
            }

            $this->logForcedShutdown();
        }
    }

    private function logForcedShutdown(): void
    {
        try {
            Log::warning('Spoolrail forcefully stopped an unresponsive outbox worker process.');
        } catch (Throwable) {
            // Shutdown must complete even when secondary logging fails.
        }
    }

    private function logLostLease(): void
    {
        try {
            Log::warning('Spoolrail lost the outbox dispatch lease and is stopping the current run.');
        } catch (Throwable) {
            // Shutdown must continue even when secondary logging fails.
        }
    }

    protected function now(): float
    {
        return hrtime(true) / 1_000_000_000;
    }

    protected function pause(): void
    {
        usleep(self::WORKER_POLL_PAUSE_MICROSECONDS);
    }
}
