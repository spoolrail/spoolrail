<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Exceptions;

use RuntimeException;
use Throwable;

class QueueHandoffException extends RuntimeException implements SpoolrailException
{
    public static function alreadyInProgress(string $subscription, string $messageId): self
    {
        return new self("Queue handoff for message [$messageId] on subscription [$subscription] is already in progress.");
    }

    public static function couldNotRetainCompletionLock(
        string $subscription,
        string $messageId,
        ?Throwable $previous = null,
    ): self {
        return new self(
            "Spoolrail handed message [$messageId] on subscription [$subscription] to Laravel Queue but could not retain its completion lock. If broker acknowledgment fails, the message may be queued again.",
            previous: $previous,
        );
    }
}
