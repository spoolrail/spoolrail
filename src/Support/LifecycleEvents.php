<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Support;

use Throwable;

class LifecycleEvents
{
    /**
     * Listener failures are reported without reaching the operation being observed.
     */
    public static function dispatch(object $event): void
    {
        try {
            event($event);
        } catch (Throwable $exception) {
            app(ThrottledReporter::class)->reportAfterTransaction($exception, per: $event::class);
        }
    }
}
