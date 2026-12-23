<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Subscriptions;

use Closure;
use GuzzleHttp\Handler\CurlMultiHandler;
use GuzzleHttp\Promise\PromiseInterface;
use GuzzleHttp\Promise\Utils;
use Throwable;
use UnexpectedValueException;

class GuzzleConsumerReactor
{
    private const int FAST_TICK_THRESHOLD_NANOSECONDS = 200_000;

    private const int FAST_TICK_STREAK_LIMIT = 10;

    private const int SPIN_BACKOFF_MICROSECONDS = 10_000;

    private const int SHUTDOWN_WAIT_NANOSECONDS = 2_000_000_000;

    /** @var array<int, PromiseInterface> */
    private array $pending = [];

    private int $completions = 0;

    private int $consecutiveFastIdleTicks = 0;

    public function __construct(
        private CurlMultiHandler $handler,
        private int $idleWaitMilliseconds,
    ) {}

    /**
     * @template TResult
     *
     * @param  Closure(TResult): void  $completed
     * @param  Closure(Throwable): void  $fail
     */
    public function track(
        PromiseInterface $operation,
        Closure $completed,
        Closure $fail,
    ): void {
        $id = spl_object_id($operation);
        $this->pending[$id] = $operation;

        $operation->then(
            function (mixed $result) use ($id, $completed): void {
                if (! isset($this->pending[$id])) {
                    return;
                }

                unset($this->pending[$id]);
                $this->completions++;

                /** @var TResult $result */
                $completed($result);
            },
            function (mixed $reason) use ($id, $fail): void {
                if (! isset($this->pending[$id])) {
                    return;
                }

                unset($this->pending[$id]);
                $this->completions++;
                $fail($reason instanceof Throwable
                    ? $reason
                    : new UnexpectedValueException('The consumer operation failed without an exception.'));
            },
        );
    }

    public function wait(?int $wakeAfterMicroseconds = null): void
    {
        if ($this->pending !== []) {
            $completionsBefore = $this->completions;
            $startedAt = hrtime(true);

            $this->handler->tick();
            Utils::queue()->run();

            if (
                $this->completions !== $completionsBefore
                || (hrtime(true) - $startedAt) >= self::FAST_TICK_THRESHOLD_NANOSECONDS
            ) {
                $this->consecutiveFastIdleTicks = 0;

                return;
            }

            $this->consecutiveFastIdleTicks++;

            if ($this->consecutiveFastIdleTicks < self::FAST_TICK_STREAK_LIMIT) {
                return;
            }

            $sleepMicroseconds = min(
                self::SPIN_BACKOFF_MICROSECONDS,
                $this->sleepBudgetMicroseconds($wakeAfterMicroseconds),
            );

            if ($sleepMicroseconds > 0) {
                usleep($sleepMicroseconds);
            }

            return;
        }

        $this->consecutiveFastIdleTicks = 0;

        $sleepMicroseconds = $this->sleepBudgetMicroseconds($wakeAfterMicroseconds);

        if ($sleepMicroseconds > 0) {
            usleep($sleepMicroseconds);
        }
    }

    public function awaitPending(): void
    {
        // A broker can still assign messages to a receive we cancel, and they stay hidden until redelivery.
        // Give open receives a moment to finish, but do not let a quiet subscription hold up shutdown.
        $deadline = hrtime(true) + self::SHUTDOWN_WAIT_NANOSECONDS;

        while ($this->pending !== [] && hrtime(true) < $deadline) {
            $this->wait();
        }
    }

    public function cancelPending(): void
    {
        $pending = $this->pending;
        $this->pending = [];
        $this->consecutiveFastIdleTicks = 0;

        if ($pending === []) {
            return;
        }

        foreach ($pending as $operation) {
            try {
                $operation->cancel();
            } catch (Throwable) {
                // Cleanup cancellation must continue cancelling sibling pending operations.
            }
        }

        $queue = Utils::queue();

        while (! $queue->isEmpty()) {
            try {
                $queue->run();
            } catch (Throwable) {
                // Cleanup draining must continue if an unrelated queued task throws.
            }
        }
    }

    private function sleepBudgetMicroseconds(?int $wakeAfterMicroseconds): int
    {
        $idleWaitMicroseconds = $this->idleWaitMilliseconds * 1_000;

        return $wakeAfterMicroseconds === null
            ? $idleWaitMicroseconds
            : min($idleWaitMicroseconds, max(0, $wakeAfterMicroseconds));
    }
}
