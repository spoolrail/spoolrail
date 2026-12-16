<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Subscriptions;

enum HandoffOutcome
{
    case Queued;
    case AlreadyCompleted;
    case InProgress;
}
