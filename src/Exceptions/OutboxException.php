<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Exceptions;

use RuntimeException;
use Spoolrail\Spoolrail\Enums\PublicationOutcome;
use Throwable;

class OutboxException extends RuntimeException implements SpoolrailException
{
    public function __construct(
        string $message = '',
        ?Throwable $previous = null,
        public readonly ?int $outboxId = null,
        public readonly ?string $connectionName = null,
        public readonly ?string $topic = null,
        public readonly ?string $messageId = null,
        public readonly ?PublicationOutcome $outcome = null,
        public readonly bool $published = false,
    ) {
        parent::__construct($message, previous: $previous);
    }

    public static function publicationFailed(
        int $outboxId,
        string $connectionName,
        string $topic,
        Throwable $previous,
        ?string $messageId = null,
    ): self {
        $message = $messageId !== null
            ? "Spoolrail could not publish outbox row [$outboxId] for message [$messageId]."
            : "Spoolrail could not publish outbox row [$outboxId].";

        return new self(
            message: $message,
            previous: $previous,
            outboxId: $outboxId,
            connectionName: $connectionName,
            topic: $topic,
            messageId: $messageId,
            outcome: $previous instanceof PublicationException ? $previous->outcome : null,
        );
    }

    public static function deletionFailed(
        int $outboxId,
        string $connectionName,
        string $topic,
        Throwable $previous,
        ?string $messageId = null,
    ): self {
        $subject = $messageId !== null
            ? "outbox row [$outboxId] for message [$messageId]"
            : "outbox row [$outboxId]";

        return new self(
            message: "Spoolrail published $subject to the broker, but could not delete the outbox row. The row remains pending for at-least-once delivery.",
            previous: $previous,
            outboxId: $outboxId,
            connectionName: $connectionName,
            topic: $topic,
            messageId: $messageId,
            published: true,
        );
    }

    public static function workerCouldNotStart(Throwable $previous): self
    {
        return new self(
            message: 'Spoolrail could not start the outbox worker process.',
            previous: $previous,
        );
    }

    public static function workerExitedUnexpectedly(string $reason): self
    {
        return new self(
            message: "Spoolrail outbox worker process $reason.",
        );
    }

    /**
     * @return array<string, bool|int|string>
     */
    public function context(): array
    {
        $context = [];

        if ($this->outboxId !== null) {
            $context['spoolrail_outbox_id'] = $this->outboxId;
        }

        if ($this->messageId !== null) {
            $context['spoolrail_message_id'] = $this->messageId;
        }

        if ($this->connectionName !== null) {
            $context['spoolrail_connection'] = $this->connectionName;
        }

        if ($this->topic !== null) {
            $context['spoolrail_topic'] = $this->topic;
        }

        if ($this->outcome instanceof PublicationOutcome) {
            $context['spoolrail_publication_outcome'] = $this->outcome->name;
        }

        if ($this->published) {
            $context['spoolrail_outbox_published'] = true;
        }

        return $context;
    }
}
