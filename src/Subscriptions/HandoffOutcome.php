<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Subscriptions;

/** @internal */
enum HandoffOutcome
{
    case Queued;
    case AlreadyCompleted;
    case InProgress;
}
