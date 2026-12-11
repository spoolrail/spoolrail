<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Contracts;

use Closure;
use Spoolrail\Spoolrail\Delivery;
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
     * Maximum number of handed-off deliveries buffered per subscription before flushing acknowledgments.
     *
     * @return positive-int
     */
    public function settlementBatchSize(): int;

    /**
     * @param  non-empty-list<Delivery<TReceipt>>  $deliveries
     * @param  Closure(list<Delivery<TReceipt>>, ?Throwable): void  $settled
     */
    public function acknowledgeBatch(
        array $deliveries,
        Closure $settled,
    ): void;

    /**
     * @param  non-empty-list<Delivery<TReceipt>>  $deliveries
     * @param  Closure(): void  $released
     * @param  Closure(Throwable): void  $fail
     */
    public function releaseBatch(
        array $deliveries,
        Closure $released,
        Closure $fail,
    ): void;
}
