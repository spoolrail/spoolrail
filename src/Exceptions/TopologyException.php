<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Exceptions;

use RuntimeException;
use Throwable;

class TopologyException extends RuntimeException implements SpoolrailException
{
    /**
     * @param  array<string, Throwable>  $failuresByConnection
     */
    public function __construct(
        string $message = '',
        ?Throwable $previous = null,
        public readonly bool $retryable = false,
        public readonly array $failuresByConnection = [],
    ) {
        parent::__construct($message, previous: $previous);
    }

    public static function retryable(string $message, ?Throwable $previous = null): self
    {
        return new self($message, previous: $previous, retryable: true);
    }

    public static function operationFailed(
        string $transport,
        string $operation,
        Throwable $previous,
        bool $retryable = false,
    ): self {
        return new self(
            "$transport topology operation failed while $operation.",
            previous: $previous,
            retryable: $retryable,
        );
    }

    /**
     * @param  array<string, Throwable>  $failuresByConnection
     */
    public static function preflightFailed(array $failuresByConnection): self
    {
        $details = array_map(
            static fn (Throwable $failure, string $connectionName): string => "[$connectionName] {$failure->getMessage()}",
            $failuresByConnection,
            array_keys($failuresByConnection),
        );

        return new self(
            "Spoolrail topology preflight failed:\n- ".implode("\n- ", $details),
            failuresByConnection: $failuresByConnection,
        );
    }

    public static function unsupportedConnection(string $connectionName): self
    {
        return new self("Spoolrail connection [$connectionName] does not provide package-managed topology.");
    }

    public static function topicNotFound(string $transport, string $topic): self
    {
        return new self("$transport topic [$topic] does not exist.");
    }

    public static function topicInUse(string $transport, string $topic, string $dependents): self
    {
        return new self("$transport topic [$topic] cannot be deleted while it has $dependents.");
    }

    public static function rabbitMqManagementInvalidResponse(string $connectionName, string $operation): self
    {
        return new self(
            "RabbitMQ connection [$connectionName] Management API returned an invalid response while $operation.",
        );
    }

    public static function rabbitMqManagementHttpError(
        string $connectionName,
        int $status,
        string $operation,
        bool $retryable = false,
    ): self {
        return new self(
            "RabbitMQ connection [$connectionName] Management API returned HTTP $status while $operation.",
            retryable: $retryable,
        );
    }

    public static function unsupportedRabbitMqVersion(string $version, string $minimumVersion): self
    {
        return new self("RabbitMQ [$version] is not supported; Spoolrail requires RabbitMQ $minimumVersion or later.");
    }

    public static function incompatibleRabbitMqDefaultQueueType(string $queueType): self
    {
        return new self(
            "RabbitMQ virtual host default queue type [$queueType] is incompatible; Spoolrail supports classic and quorum queues.",
        );
    }

    public static function incompatibleRabbitMqSetting(
        string $resourceType,
        string $name,
        string $setting,
        bool|string $expected,
    ): self {
        return new self(
            "RabbitMQ $resourceType [$name] is incompatible: [$setting] must be ".var_export($expected, true).'.',
        );
    }

    public static function incompatibleRabbitMqQueueType(string $queueName): self
    {
        return new self("RabbitMQ queue [$queueName] is incompatible: queue type must be classic or quorum.");
    }

    public static function rabbitMqSingleActiveConsumerMismatch(string $queueName, bool $actual, bool $expected): self
    {
        $actualState = $actual ? 'enabled' : 'disabled';
        $expectedState = $expected ? 'enabled' : 'disabled';
        $matchingSetting = var_export($actual, true);

        return new self(
            "RabbitMQ queue [$queueName] is incompatible: single active consumer is [$actualState] while this connection requires [$expectedState]. RabbitMQ cannot change this after creation. Set [single_active_consumer] to $matchingSetting to keep the queue, or pause publishers while you drain, delete, and synchronize it.",
        );
    }

    public static function rabbitMqQuorumQueueHasFiniteDeliveryLimit(string $queueName, int $deliveryLimit): self
    {
        return new self(
            "RabbitMQ quorum queue [$queueName] has an effective finite delivery limit of $deliveryLimit; Spoolrail requires unlimited delivery attempts.",
        );
    }

    public static function rabbitMqQuorumQueueMissingUnlimitedDeliveryLimit(string $queueName): self
    {
        return new self("RabbitMQ quorum queue [$queueName] does not have a verifiable unlimited delivery limit.");
    }

    public static function incompatibleRabbitMqQueueBindings(string $queueName, string $exchangeName): self
    {
        return new self(
            "RabbitMQ queue [$queueName] must have only one non-default exchange binding, from topic [$exchangeName].",
        );
    }

    public static function rabbitMqPolicyCannotBeEvaluated(string $policyName): self
    {
        return new self("RabbitMQ policy [$policyName] cannot be evaluated safely.");
    }

    public static function conflictingSqsQueueType(string $existingQueueName, string $expectedQueueName): self
    {
        return new self(
            "AWS SQS queue [$existingQueueName] represents this subscription with a different queue type from expected queue [$expectedQueueName]. Changing [fifo] selects replacement topology; use a replacement connection and subscription name, or fully drain and remove the old queue before synchronizing.",
        );
    }

    public static function incompatibleSqsQueueArn(string $queueName, string $expectedArn): self
    {
        return new self(
            "AWS SQS queue [$queueName] is incompatible with Spoolrail: queue ARN must be [$expectedArn].",
        );
    }

    public static function missingSqsQueueUrl(string $queueName): self
    {
        return new self(
            "AWS SQS queue [$queueName] is incompatible with Spoolrail: GetQueueUrl returned no URL.",
        );
    }

    public static function missingSqsQueueArn(string $queueName): self
    {
        return new self("AWS SQS queue [$queueName] is incompatible with Spoolrail: [QueueArn] is missing.");
    }

    public static function incompatibleSnsTopicSetting(string $topic, string $setting, string $required): self
    {
        return new self(
            "AWS SNS topic [$topic] is incompatible with Spoolrail: [$setting] must be [$required]; Spoolrail does not mutate existing topics.",
        );
    }

    public static function incompatibleSqsQueueSetting(string $queue, string $setting, string $required): self
    {
        return new self(
            "AWS SQS queue [$queue] is incompatible with Spoolrail: [$setting] must be [$required]; Spoolrail does not mutate existing queues.",
        );
    }

    public static function awsAccountMismatch(string $expectedAccountId, string $actualAccountId): self
    {
        return new self(
            "AWS topology management requires credentials for resource-owning account [$expectedAccountId], but the current identity belongs to account [$actualAccountId]. Assume a role in the owning account before continuing.",
        );
    }

    public static function snsSubscriptionRequiresRawDelivery(string $queueName): self
    {
        return new self("The AWS SNS subscription for SQS queue [$queueName] must enable raw message delivery.");
    }

    public static function unexpectedAwsResourceArn(string $createdArn, string $expectedArn): self
    {
        return new self("AWS created resource [$createdArn] while Spoolrail expected [$expectedArn].");
    }

    public static function missingSqsQueuePolicySource(string $queue): self
    {
        return new self(
            "AWS SQS queue [$queue] has no Spoolrail SNS source in its policy, so its subscription cannot be removed safely.",
        );
    }

    public static function unreadableSqsQueuePolicy(string $queue): self
    {
        return new self("AWS SQS queue [$queue] has a policy Spoolrail cannot read safely.");
    }

    public static function conflictingSqsQueuePolicy(string $queue): self
    {
        return new self("AWS SQS queue [$queue] has a conflicting [SpoolrailSnsPublish] policy statement.");
    }

    public static function pubSubSubscriptionTopicMismatch(string $subscription, string $expectedTopic): self
    {
        return new self(
            "Google Pub/Sub subscription [$subscription] is incompatible with Spoolrail: it must belong to topic [$expectedTopic].",
        );
    }

    public static function pubSubSubscriptionMustUsePullDelivery(string $subscription): self
    {
        return new self(
            "Google Pub/Sub subscription [$subscription] is incompatible with Spoolrail: it must use pull delivery.",
        );
    }

    public static function pubSubSubscriptionMessageOrderingMismatch(
        string $subscription,
        bool $actual,
        bool $expected,
    ): self {
        $actualState = $actual ? 'enabled' : 'disabled';
        $expectedState = $expected ? 'enabled' : 'disabled';
        $matchingSetting = var_export($actual, true);

        return new self(
            "Google Pub/Sub subscription [$subscription] is incompatible with Spoolrail: message ordering is [$actualState] while this connection requires [$expectedState]. Google Pub/Sub cannot change this after creation. Set [message_ordering] to $matchingSetting to keep the subscription, or pause publishers while you drain, delete, and synchronize it.",
        );
    }
}
