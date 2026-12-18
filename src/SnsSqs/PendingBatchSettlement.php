<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\SnsSqs;

use Closure;
use Throwable;

class PendingBatchSettlement
{
    /** @var list<Receipt> */
    private array $settled = [];

    private ?Throwable $failure = null;

    private bool $completed = false;

    /**
     * @param  Closure(list<Receipt>, ?Throwable): void  $complete
     */
    public function __construct(
        private int $pendingChunks,
        private Closure $complete,
    ) {}

    public function startRetry(): void
    {
        $this->pendingChunks++;
    }

    /**
     * @param  list<Receipt>  $receipts
     */
    public function recordSettled(array $receipts): void
    {
        array_push($this->settled, ...$receipts);
    }

    public function recordFailure(Throwable $exception): void
    {
        $this->failure ??= $exception;
    }

    public function finishChunk(): void
    {
        $this->pendingChunks--;

        if ($this->pendingChunks > 0 || $this->completed) {
            return;
        }

        $this->completed = true;
        ($this->complete)($this->settled, $this->failure);
    }
}
