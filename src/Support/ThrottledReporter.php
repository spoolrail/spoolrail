<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Support;

use Closure;
use Illuminate\Cache\RateLimiter;
use Illuminate\Contracts\Container\Container;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Throwable;

class ThrottledReporter
{
    public function __construct(
        private Container $container,
        private ExceptionHandler $exceptions,
    ) {}

    public function reportException(
        string $key,
        int $cooldown,
        Throwable $exception,
    ): bool {
        return $this->run(
            $key,
            $cooldown,
            fn () => $this->exceptions->report($exception),
        );
    }

    /**
     * @param  Closure(): void  $report
     */
    public function run(
        string $key,
        int $cooldown,
        Closure $report,
    ): bool {
        if (! $this->shouldReport($key, $cooldown)) {
            return false;
        }

        try {
            $report();
        } catch (Throwable) {
            // Reporting failures must not interrupt runtime loops.
        }

        return true;
    }

    public static function rootCauseClass(?Throwable $exception): string
    {
        if (! $exception instanceof Throwable) {
            return 'none';
        }

        while ($exception->getPrevious() instanceof Throwable) {
            $exception = $exception->getPrevious();
        }

        return $exception::class;
    }

    private function shouldReport(string $key, int $cooldown): bool
    {
        if ($cooldown <= 0) {
            return true;
        }

        try {
            return $this->container->make(RateLimiter::class)->attempt(
                $key,
                1,
                static fn (): bool => true,
                $cooldown,
            ) !== false;
        } catch (Throwable) {
            return true;
        }
    }
}
