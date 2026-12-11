<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\PubSub;

use Closure;
use Spoolrail\Spoolrail\Delivery;
use Throwable;

/** @internal */
class AcknowledgmentBatch
{
    /** @var list<Delivery<Receipt>> */
    private array $settled = [];

    private ?Throwable $failure = null;

    /**
     * @param  Closure(list<Delivery<Receipt>>, ?Throwable): void  $onSettled
     */
    public function __construct(
        private int $pendingOperations,
        private Closure $onSettled,
    ) {}

    /**
     * @param  list<Delivery<Receipt>>  $deliveries
     */
    public function recordSettled(array $deliveries): void
    {
        array_push($this->settled, ...$deliveries);
    }

    public function recordFailure(Throwable $failure): void
    {
        $this->failure ??= $failure;
    }

    public function finishOperation(): void
    {
        $this->pendingOperations--;

        if ($this->pendingOperations === 0) {
            ($this->onSettled)($this->settled, $this->failure);
        }
    }
}
