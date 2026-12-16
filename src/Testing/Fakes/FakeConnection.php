<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Testing\Fakes;

use ArrayObject;
use Carbon\CarbonImmutable;
use LogicException;
use Override;
use Spoolrail\Spoolrail\Connection;
use Spoolrail\Spoolrail\Contracts\CanManageTopology;
use Spoolrail\Spoolrail\Message;
use Spoolrail\Spoolrail\MessageEnvelope;

/**
 * @internal
 *
 * @phpstan-import-type RecordedPublication from SpoolrailFake
 */
class FakeConnection extends Connection
{
    /**
     * @param  ArrayObject<int, RecordedPublication>  $publications
     */
    public function __construct(
        private ArrayObject $publications,
        private ?string $fakeConnectionName,
        MessageEnvelope $envelope,
    ) {
        parent::__construct(
            driver: static function (): never {
                throw new LogicException('Cannot resolve a transport driver while Spoolrail is faked.');
            },
            envelope: $envelope,
        );
    }

    /**
     * @param  array<string, string>  $headers
     */
    #[Override]
    public function publish(
        string $topic,
        Message $message,
        array $headers = [],
        ?string $orderingKey = null,
    ): Message {
        $this->publications->append([
            'connection' => $this->fakeConnectionName,
            'topic' => $topic,
            'type' => $message->type,
            'payload' => $message->payload,
            'headers' => $headers,
            'orderingKey' => $orderingKey,
        ]);

        return $message->withPublishedAt(CarbonImmutable::now('UTC'));
    }

    #[Override]
    public function topology(): ?CanManageTopology
    {
        return null;
    }
}
