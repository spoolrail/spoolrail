<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail;

use Carbon\CarbonImmutable;
use DateTimeImmutable;
use DateTimeZone;
use JsonException;
use Ramsey\Uuid\Uuid;
use Spoolrail\Spoolrail\Exceptions\InvalidMessageException;
use stdClass;

class MessageEnvelope
{
    private const string TIMESTAMP_FORMAT = 'Y-m-d\TH:i:s.u\Z';

    public function encode(Message $message): string
    {
        try {
            return json_encode([
                'id' => $message->id,
                'type' => $message->type,
                'payload' => array_is_list($message->payload)
                    ? (object) $message->payload
                    : $message->payload,
                'published_at' => $message->publishedAt?->format(self::TIMESTAMP_FORMAT),
            ], JSON_THROW_ON_ERROR);
        } catch (JsonException $exception) {
            throw InvalidMessageException::encodingFailed($exception);
        }
    }

    public function decode(string $json): Message
    {
        try {
            $decoded = json_decode($json, associative: false, flags: JSON_THROW_ON_ERROR);
        } catch (JsonException $exception) {
            throw InvalidMessageException::malformedJson($exception);
        }

        if (! $decoded instanceof stdClass) {
            throw InvalidMessageException::mustBeObject();
        }

        $envelope = get_object_vars($decoded);

        return Message::fromEnvelope(
            $this->id($envelope),
            $this->type($envelope),
            $this->payload($envelope),
            $this->publishedAt($envelope),
        );
    }

    /**
     * @param  array<array-key, mixed>  $envelope
     */
    private function id(array $envelope): string
    {
        $id = $envelope['id'] ?? null;

        /*
         * Publish UUIDv7 IDs, but accept any UUID version on receipt so a future
         * version change need not require consumers to be deployed first.
         */
        if (! is_string($id) || ! Uuid::isValid($id)) {
            throw InvalidMessageException::invalidId();
        }

        return $id;
    }

    /**
     * @param  array<array-key, mixed>  $envelope
     */
    private function type(array $envelope): string
    {
        $type = $envelope['type'] ?? null;

        if (is_string($type) && Message::isValidType($type)) {
            return $type;
        }

        throw InvalidMessageException::invalidEnvelopeType();
    }

    /**
     * @param  array<array-key, mixed>  $envelope
     * @return array<array-key, mixed>
     */
    private function payload(array $envelope): array
    {
        $payload = $envelope['payload'] ?? null;

        if (! $payload instanceof stdClass) {
            throw InvalidMessageException::payloadMustBeObject();
        }

        return $this->objectToArray($payload);
    }

    /**
     * @return array<array-key, mixed>
     */
    private function objectToArray(stdClass $object): array
    {
        return array_map(
            $this->normalizeValue(...),
            get_object_vars($object),
        );
    }

    private function normalizeValue(mixed $value): mixed
    {
        if ($value instanceof stdClass) {
            return $this->objectToArray($value);
        }

        if (is_array($value)) {
            return array_map($this->normalizeValue(...), $value);
        }

        return $value;
    }

    /**
     * @param  array<array-key, mixed>  $envelope
     */
    private function publishedAt(array $envelope): CarbonImmutable
    {
        $timestamp = $envelope['published_at'] ?? null;

        if (! is_string($timestamp) || str_contains($timestamp, "\0")) {
            throw InvalidMessageException::invalidTimestamp();
        }

        // PHP's u format rejects more than 6 fractional digits, so truncate finer precision (e.g. nanoseconds) first.
        $timestamp = preg_replace('/(\.\d{6})\d+/', '$1', $timestamp, 1) ?? $timestamp;

        /*
         * Publish one canonical format, but accept equivalent representations on receipt
         * so future timestamp format changes need not require consumers to be deployed first.
         */
        $formats = [
            self::TIMESTAMP_FORMAT, // 2026-07-15T14:23:08.417123Z
            'Y-m-d\TH:i:s\Z', // 2026-07-15T14:23:08Z
            'Y-m-d\TH:i:s.uP', // 2026-07-15T17:23:08.417123+03:00
            'Y-m-d\TH:i:sP', // 2026-07-15T17:23:08+03:00
        ];

        foreach ($formats as $format) {
            $publishedAt = DateTimeImmutable::createFromFormat('!'.$format, $timestamp, new DateTimeZone('UTC'));
            if ($publishedAt === false) {
                continue;
            }
            if (DateTimeImmutable::getLastErrors() !== false) {
                continue;
            }

            if (abs($publishedAt->getOffset()) >= 24 * 60 * 60) {
                continue;
            }

            // Carbon's P validator restricts offset minutes, so match the parsed offset literally.
            $validationFormat = str_replace('P', $publishedAt->format('P'), $format);

            if (CarbonImmutable::hasFormat($timestamp, $validationFormat)) {
                return CarbonImmutable::instance($publishedAt)->utc();
            }
        }

        throw InvalidMessageException::invalidTimestamp();
    }
}
