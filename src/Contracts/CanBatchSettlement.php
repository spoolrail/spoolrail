<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Contracts;

use Closure;
use Throwable;

/**
 * @template TReceipt
 *
 * Consumer settlement operations invoke their outcome closure exactly once,
 * either inline or later. A failure reported through a closure leaves the
 * driver usable; unusable shared transport state throws instead.
 */
interface CanBatchSettlement
{
    /**
     * Maximum number of handed-off receipts buffered per subscription before flushing acknowledgments.
     *
     * @return positive-int
     */
    public function settlementBatchSize(): int;

    /**
     * Invoke `$settled` once with the confirmed subset of `$receipts` and `null` on complete success,
     * or a `Throwable` when any receipt failed.
     *
     * @param  non-empty-list<TReceipt>  $receipts
     * @param  Closure(list<TReceipt>, ?Throwable): void  $settled
     */
    public function acknowledgeBatch(
        array $receipts,
        Closure $settled,
    ): void;

    /**
     * @param  non-empty-list<TReceipt>  $receipts
     * @param  Closure(): void  $released
     * @param  Closure(Throwable): void  $fail
     */
    public function releaseBatch(
        array $receipts,
        Closure $released,
        Closure $fail,
    ): void;
}
