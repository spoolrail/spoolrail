<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\RabbitMq;

use Spoolrail\Spoolrail\Exceptions\ConfigurationException;

class ResourceName
{
    public const int MAX_BYTES = 255;

    public static function queue(string $ownershipPrefix, string $subscription): string
    {
        $queueName = "$ownershipPrefix--$subscription";

        if (strlen($queueName) > self::MAX_BYTES) {
            throw ConfigurationException::derivedSubscriptionNameTooLong(
                $subscription,
                $ownershipPrefix,
                'RabbitMQ queue',
                $queueName,
                self::MAX_BYTES,
            );
        }

        return $queueName;
    }

    public static function topic(string $topic): string
    {
        if (strlen($topic) > self::MAX_BYTES) {
            throw ConfigurationException::derivedTopicNameTooLong(
                $topic,
                'RabbitMQ exchange',
                $topic,
                self::MAX_BYTES,
            );
        }

        return $topic;
    }
}
