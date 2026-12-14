<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Exceptions;

use RuntimeException;
use Throwable;

class ConsumerException extends RuntimeException implements SpoolrailException
{
    public static function subscriptionFailed(string $subscription, Throwable $previous): self
    {
        return new self(
            "Spoolrail subscription [$subscription] failed while consuming.",
            previous: $previous,
        );
    }

    public static function consumerStopped(?Throwable $previous = null): self
    {
        return new self(
            'Transport consumption stopped unexpectedly.',
            previous: $previous,
        );
    }

    public static function settlementFailed(Throwable $previous): self
    {
        return new self(
            'The transport could not settle a message after handing it to Laravel Queue.',
            previous: $previous,
        );
    }

    public static function openDatabaseTransaction(): self
    {
        return new self(
            "Laravel's database Queue cannot accept a Spoolrail handoff while its connection has an open transaction. Commit or roll back that transaction before consuming, or use another Queue connection.",
        );
    }

    public static function unexpectedCompletionLockOwner(string $subscription, string $messageId): self
    {
        return new self(
            "Queue handoff completion lock for message [$messageId] on subscription [$subscription] has an unexpected owner.",
        );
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

    /** @param  non-empty-list<string>  $subscriptionNames */
    public static function consumerProcessFailed(
        array $subscriptionNames,
        Throwable $previous,
    ): self {
        return new self(
            'Spoolrail consumer process for subscriptions ['.implode(', ', $subscriptionNames).'] failed.',
            previous: $previous,
        );
    }

    /** @param  non-empty-list<string>  $subscriptionNames */
    public static function consumerProcessCouldNotStart(
        array $subscriptionNames,
        Throwable $previous,
    ): self {
        return new self(
            'Spoolrail could not start the consumer process for subscriptions ['.implode(', ', $subscriptionNames).'].',
            previous: $previous,
        );
    }

    /** @param  non-empty-list<string>  $subscriptionNames */
    public static function consumerProcessExitedUnexpectedly(
        array $subscriptionNames,
        string $reason,
    ): self {
        return new self(
            'Spoolrail consumer process for subscriptions ['.implode(', ', $subscriptionNames)."] $reason.",
        );
    }

    public static function terminationSignalWasNotStored(?Throwable $previous = null): self
    {
        return new self(
            'Spoolrail could not store the consumer termination signal.',
            previous: $previous,
        );
    }

    public static function terminationSignalCouldNotBeRead(Throwable $previous): self
    {
        return new self(
            'Spoolrail could not read the consumer termination signal.',
            previous: $previous,
        );
    }
}
