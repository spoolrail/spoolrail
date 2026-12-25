<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Exceptions;

use InvalidArgumentException;
use JsonException;

class InvalidMessageException extends InvalidArgumentException implements SpoolrailException
{
    public static function invalidType(): self
    {
        return new self('The message type must be a non-empty valid UTF-8 string of at most 255 bytes.');
    }

    public static function invalidPayload(): self
    {
        return new self('The message payload must be an empty or associative array.');
    }

    public static function invalidTopic(string $topic): self
    {
        return new self(
            "Topic [$topic] must contain between 3 and 251 ASCII characters, begin with a letter, otherwise contain only letters, digits, hyphens, and underscores, and avoid transport-reserved beginnings.",
        );
    }

    public static function tooManyHeaders(int $limit = 10): self
    {
        return new self("A message publication may contain at most $limit headers.");
    }

    public static function invalidHeaderKey(int|string $key): self
    {
        return new self(
            "Message header key [$key] must begin with a lowercase letter and contain only lowercase letters, digits, and single hyphens between non-empty segments.",
        );
    }

    public static function headerKeyTooLong(string $key, int $limit = 128): self
    {
        return new self("Message header [$key] exceeds the $limit-byte limit.");
    }

    public static function headerValueMustBeString(string $key): self
    {
        return new self("Message header [$key] must have a string value.");
    }

    public static function invalidHeaderValue(string $key): self
    {
        return new self(
            "Message header [$key] must be a non-empty string using only portable UTF-8 characters (no emoji or control characters).",
        );
    }

    public static function headerValueTooLong(string $key, int $limit = 1_024): self
    {
        return new self("Message header [$key] exceeds the $limit-byte value limit.");
    }

    public static function transformedHeadersMustBeArray(mixed $result): self
    {
        $type = get_debug_type($result);

        return new self(
            "Headers from the transformHeadersUsing() callback were not applied. The callback must return an array, but returned $type.",
        );
    }

    public static function invalidTransformedHeaders(self $previous): self
    {
        return new self(
            "Headers from the transformHeadersUsing() callback were not applied. {$previous->getMessage()}",
            previous: $previous,
        );
    }

    public static function invalidOrderingKey(): self
    {
        return new self('The ordering key must contain between 1 and 128 printable ASCII characters without spaces.');
    }

    public static function encodingFailed(JsonException $previous): self
    {
        return new self(
            'The message envelope could not be encoded as JSON.',
            previous: $previous,
        );
    }

    public static function malformedJson(JsonException $previous): self
    {
        return new self(
            'The message envelope must contain valid JSON.',
            previous: $previous,
        );
    }

    public static function mustBeObject(): self
    {
        return new self('The message envelope must be a JSON object.');
    }

    public static function invalidId(): self
    {
        return new self('The message envelope must contain a valid UUID.');
    }

    public static function invalidEnvelopeType(): self
    {
        return new self(
            'The message envelope must contain a non-empty valid UTF-8 type of at most 255 bytes.',
        );
    }

    public static function payloadMustBeObject(): self
    {
        return new self('The message envelope must contain a JSON object payload.');
    }

    public static function invalidTimestamp(): self
    {
        return new self('The message envelope must contain a valid ISO 8601 timestamp with a timezone.');
    }

    public static function corruptStoredHeaders(): self
    {
        return new self('The stored message headers must be an array.');
    }
}
