<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Support;

use Closure;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Support\Facades\Log;
use Illuminate\Support\Facades\RateLimiter;
use Throwable;

class ThrottledReporter
{
    public function __construct(private ExceptionHandler $exceptions) {}

    /**
     * Reports a root cause once per subject and cooldown. Exceptions created at the same
     * place are the same root cause, whatever their messages say.
     */
    public function report(
        Throwable $exception,
        int|string $per,
        bool $reportWhenCacheFails = true,
    ): void {
        $rootCause = $exception;

        while ($rootCause->getPrevious() instanceof Throwable) {
            $rootCause = $rootCause->getPrevious();
        }

        $this->throttle(
            $rootCause::class."|{$rootCause->getFile()}:{$rootCause->getLine()}|$per",
            fn () => $this->exceptions->report($exception),
            $reportWhenCacheFails,
        );
    }

    /**
     * For failures in application callbacks, which can run inside the application's transaction.
     */
    public function reportAfterTransaction(Throwable $exception, string $per): void
    {
        $report = fn () => $this->report($exception, $per, reportWhenCacheFails: false);

        // Throttling writes to the cache. With a database cache, doing that inside an
        // open transaction can block other publishers or deadlock the transaction.
        $outermostTransaction = app()->bound('db.transactions')
            ? app('db.transactions')->callbackApplicableTransactions()->first()
            : null;

        if ($outermostTransaction === null) {
            $report();

            return;
        }

        $outermostTransaction->addCallback($report);
        $outermostTransaction->addCallbackForRollback($report);
    }

    /**
     * @param  'error'|'warning'  $level
     * @param  array<string, mixed>  $context
     */
    public function log(string $level, string $message, array $context, string $per): void
    {
        $this->throttle("$message|$per", static fn () => Log::{$level}($message, $context));
    }

    private function throttle(string $key, Closure $report, bool $reportWhenCacheFails = true): void
    {
        if (! $this->shouldReport($key, $reportWhenCacheFails)) {
            return;
        }

        try {
            $report();
        } catch (Throwable) {
            // Reporting failures must not interrupt the work being reported on.
        }
    }

    private function shouldReport(string $key, bool $reportWhenCacheFails): bool
    {
        $cooldown = ConfigValue::parseInt(config('spoolrail.exception_cooldown')) ?? 60;

        if ($cooldown <= 0) {
            return true;
        }

        try {
            return RateLimiter::attempt(
                'spoolrail:error:'.hash('xxh128', $key),
                1,
                static fn (): bool => true,
                $cooldown,
            ) !== false;
        } catch (Throwable) {
            return $reportWhenCacheFails;
        }
    }
}
