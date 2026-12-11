<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Exceptions;

use InvalidArgumentException;
use Spoolrail\Spoolrail\Contracts\MessageHandler;
use Throwable;

class ConfigurationException extends InvalidArgumentException implements SpoolrailException
{
    public static function invalidDefaultConnection(): self
    {
        return new self('Spoolrail default connection must be a non-empty string.');
    }

    public static function undefinedConnection(string $connectionName): self
    {
        return new self("Spoolrail connection [$connectionName] is not defined.");
    }

    public static function invalidConnectionConfig(string $connectionName): self
    {
        return new self("Spoolrail connection [$connectionName] config must be an array.");
    }

    public static function invalidConnectionDriver(string $connectionName): self
    {
        return new self("Spoolrail connection [$connectionName] must define a non-empty string [driver].");
    }

    public static function unsupportedDriver(string $driverName): self
    {
        return new self("Spoolrail driver [$driverName] is not supported.");
    }

    public static function missingDriverDependency(string $driver, string $packageConstraint): self
    {
        return new self("The $driver driver requires $packageConstraint. Install it in the application before selecting this driver.");
    }

    public static function rabbitMqSetting(
        string $connectionName,
        string $setting,
        string $requirement,
        ?Throwable $previous = null,
    ): self {
        return new self("RabbitMQ connection [$connectionName] setting [$setting] $requirement.", previous: $previous);
    }

    public static function snsSqsSetting(
        string $connectionName,
        string $setting,
        string $requirement,
        ?Throwable $previous = null,
    ): self {
        return new self("SNS/SQS connection [$connectionName] setting [$setting] $requirement.", previous: $previous);
    }

    public static function pubSubSetting(
        string $connectionName,
        string $setting,
        string $requirement,
        ?Throwable $previous = null,
    ): self {
        return new self("Google Pub/Sub connection [$connectionName] setting [$setting] $requirement.", previous: $previous);
    }

    public static function invalidTopic(string $topic): self
    {
        return new self(
            "Topic [$topic] must contain between 3 and 251 ASCII characters, begin with a letter, otherwise contain only letters, digits, hyphens, and underscores, and avoid transport-reserved beginnings.",
        );
    }

    public static function invalidSubscriptionTopic(string $topic): self
    {
        return new self(
            "Subscription topic [$topic] must contain between 3 and 251 ASCII characters, begin with a letter, otherwise contain only letters, digits, hyphens, and underscores, and avoid transport-reserved beginnings.",
        );
    }

    public static function invalidSubscriptionName(string $name): self
    {
        return new self(
            "Subscription name [$name] must contain between 3 and 50 ASCII characters, begin with a letter, and otherwise contain only letters, digits, hyphens, and underscores.",
        );
    }

    public static function invalidSubscriptionHandler(string $handler): self
    {
        return new self(
            "Subscription handler [$handler] must be a concrete class implementing ".MessageHandler::class.'.',
        );
    }

    public static function subscriptionAlreadyRegistered(string $name): self
    {
        return new self("Subscription [$name] has already been registered.");
    }

    public static function subscriptionNotRegistered(string $name): self
    {
        return new self("Subscription [$name] has not been registered.");
    }

    public static function emptySubscriptionSetting(string $label): self
    {
        return new self("$label must not be empty.");
    }

    public static function noActiveSubscriptions(string $connectionName): self
    {
        return new self("Spoolrail connection [$connectionName] has no active subscriptions.");
    }

    public static function derivedTopicNameTooLong(
        string $logicalTopic,
        string $resourceLabel,
        string $physicalName,
        int $maxBytes,
    ): self {
        return new self(
            "Logical topic [$logicalTopic] derives $resourceLabel [$physicalName], which exceeds the $maxBytes-byte transport limit.",
        );
    }

    public static function derivedSubscriptionNameTooLong(
        string $subscription,
        string $ownershipPrefix,
        string $resourceLabel,
        string $physicalName,
        int $maxBytes,
    ): self {
        return new self(
            "Logical subscription [$subscription] with ownership prefix [$ownershipPrefix] derives $resourceLabel [$physicalName], which exceeds the $maxBytes-byte transport limit.",
        );
    }

    public static function missingOwnershipPrefix(): self
    {
        return new self(
            'Spoolrail ownership prefix is required for receive-side operations. Set [SPOOLRAIL_PREFIX] to a stable application identifier.',
        );
    }

    public static function invalidOwnershipPrefix(): self
    {
        return new self(
            'Spoolrail ownership prefix must contain at most 23 ASCII characters, begin with a letter, otherwise contain only letters, digits, hyphens, and underscores without consecutive or trailing hyphens, and avoid transport-reserved beginnings.',
        );
    }

    public static function invalidFormerOwnershipPrefix(): self
    {
        return new self(
            'Former Spoolrail ownership prefix must begin with an ASCII letter and contain only ASCII letters, digits, hyphens, and underscores without consecutive or trailing hyphens.',
        );
    }

    public static function cannotRetireCurrentOwnershipPrefix(string $currentPrefix): self
    {
        return new self("Ownership prefix [$currentPrefix] is current and cannot be supplied as a retired prefix.");
    }

    public static function unsupportedHandoffIdempotencyCacheStore(?string $store): self
    {
        $name = $store ?? 'default';

        return new self(
            "Spoolrail Queue handoff idempotency requires a cache store backed by Laravel atomic locks, and the [$name] cache store is not supported. Configure [spoolrail.handoff_idempotency.cache_store] with a supported store.",
        );
    }

    public static function invalidHandoffIdempotencyExpiry(): self
    {
        return new self('Spoolrail Queue handoff idempotency expiry must be a positive integer.');
    }

    public static function handoffIdempotencyExpiryTooShort(
        int $expiry,
        string $connectionName,
        string $setting,
        int $timeout,
    ): self {
        return new self(
            "Spoolrail Queue handoff idempotency expiry ($expiry seconds) must be greater than connection [$connectionName] setting [$setting] ($timeout seconds).",
        );
    }

    public static function invalidOutboxDatabaseConnection(): self
    {
        return new self('Spoolrail outbox connection must be null or a non-empty Laravel database connection name.');
    }

    public static function invalidOutboxConcurrency(): self
    {
        return new self('Spoolrail outbox concurrency must be a positive integer.');
    }

    public static function invalidOutboxExceptionCooldown(): self
    {
        return new self('Spoolrail outbox exception cooldown must be a non-negative integer.');
    }

    public static function unsupportedOutboxRuntime(string $reason): self
    {
        return new self("Spoolrail cannot run concurrent outbox workers because $reason");
    }

    public static function invalidPublisherRetrySetting(string $setting): self
    {
        return new self("Spoolrail publisher retry setting [$setting] must be a non-negative integer.");
    }

    public static function invalidConsumerSetting(
        string $setting,
        string $requirement = 'must be a positive integer',
    ): self {
        return new self("Spoolrail consumer setting [$setting] $requirement.");
    }

    public static function missingConsumerSubscriptions(): self
    {
        return new self('A consumer process requires at least one subscription.');
    }

    public static function mixedConsumerConnections(): self
    {
        return new self('A consumer process cannot mix Spoolrail connections.');
    }

    public static function unsupportedTerminationCacheStore(string $storeName): self
    {
        return new self(
            "Spoolrail consumer termination requires a cross-process default cache store; [$storeName] is not supported.",
        );
    }

    public static function unsupportedProcessRuntime(string $reason): self
    {
        return new self("Spoolrail consumer supervision is unavailable: $reason");
    }
}
