<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Subscriptions;

use Closure;
use Illuminate\Cache\Lock;

/** @internal */
class HandoffLock
{
    private bool $promoted = false;

    /**
     * @param  Closure(): bool  $complete
     */
    public function __construct(
        private Lock $attemptLock,
        private Closure $complete,
        private bool $promotesInPlace,
    ) {}

    public function complete(): bool
    {
        $completed = ($this->complete)();

        if ($this->promotesInPlace) {
            $this->promoted = $completed;
        }

        return $completed;
    }

    public function release(): void
    {
        if (! $this->promoted) {
            $this->attemptLock->release();
        }
    }
}
