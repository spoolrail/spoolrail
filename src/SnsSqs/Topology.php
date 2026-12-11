<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\SnsSqs;

use Aws\Exception\AwsException;
use Aws\Sns\SnsClient;
use Aws\Sqs\SqsClient;
use Aws\Sts\StsClient;
use Spoolrail\Spoolrail\Contracts\CanManageTopology;
use Spoolrail\Spoolrail\Contracts\TopologyPlan;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\TopologyException;
use Spoolrail\Spoolrail\Subscriptions\Subscription;
use Throwable;

class Topology implements CanManageTopology
{
    private const array FIFO_QUEUE_ATTRIBUTES = [
        'FifoQueue' => 'true',
        'DeduplicationScope' => 'messageGroup',
        'FifoThroughputLimit' => 'perMessageGroupId',
    ];

    private const array FIFO_TOPIC_ATTRIBUTES = [
        'FifoTopic' => 'true',
        'FifoThroughputScope' => 'MessageGroup',
    ];

    public function __construct(
        private ConnectionConfig $config,
        private SnsClient $sns,
        private SqsClient $sqs,
        private StsClient $sts,
        private QueuePolicy $queuePolicy,
    ) {}

    public static function isRetryable(AwsException $exception): bool
    {
        $status = $exception->getStatusCode();

        if (in_array($status, [null, 408, 429], true) || $status >= 500) {
            return true;
        }

        $errorCode = (string) $exception->getAwsErrorCode();

        return stripos($errorCode, 'throttl') !== false
            || in_array($errorCode, ['RequestLimitExceeded', 'TooManyRequestsException'], true);
    }

    /**
     * @param  list<Subscription>  $subscriptions
     */
    public function planSync(array $subscriptions, string $ownershipPrefix): TopologyPlan
    {
        try {
            return $this->buildPlan($subscriptions, $ownershipPrefix);
        } catch (ConfigurationException|TopologyException $exception) {
            throw $exception;
        } catch (AwsException $exception) {
            throw TopologyException::operationFailed(
                'AWS',
                'planning synchronization',
                $exception,
                retryable: self::isRetryable($exception),
            );
        } catch (Throwable $exception) {
            throw TopologyException::operationFailed('AWS', 'planning synchronization', $exception);
        }
    }

    /**
     * @param  list<Subscription>  $subscriptions
     * @return list<string>
     */
    public function undeclaredSubscriptionResourceNames(
        array $subscriptions,
        string $ownershipPrefix,
    ): array {
        try {
            $this->ensureCallerMatchesOwningAccount();

            $queueNames = array_values(array_filter(
                array_keys($this->ownedQueueUrls($ownershipPrefix)),
                $this->matchesConfiguredQueueType(...),
            ));
            $declared = array_map(
                fn (Subscription $subscription): string => ResourceName::queue(
                    $ownershipPrefix,
                    $subscription->name(),
                    $this->config->fifo(),
                ),
                $subscriptions,
            );
            $undeclared = array_values(array_diff($queueNames, $declared));

            sort($undeclared);

            return $undeclared;
        } catch (ConfigurationException|TopologyException $exception) {
            throw $exception;
        } catch (Throwable $exception) {
            throw TopologyException::operationFailed('AWS', 'listing application-owned SQS queues', $exception);
        }
    }

    public function deleteSubscription(string $physicalName): void
    {
        try {
            $queueUrl = $this->findQueueUrl($physicalName);

            if ($queueUrl === null) {
                return;
            }

            $attributes = $this->findQueueAttributes($queueUrl);

            if ($attributes === null) {
                return;
            }

            $queueArn = $this->queueArn($physicalName, $attributes);
            $topicArn = $this->queuePolicy->sourceTopicArn(
                $physicalName,
                $attributes['Policy'] ?? null,
                $queueArn,
            );

            $this->unsubscribeQueue($topicArn, $queueArn);
            $this->deleteQueueIfPresent($queueUrl);
        } catch (TopologyException $exception) {
            throw $exception;
        } catch (Throwable $exception) {
            throw TopologyException::operationFailed('AWS', "deleting SQS queue [$physicalName]", $exception);
        }
    }

    public function deleteTopic(string $topic): void
    {
        try {
            $physicalTopic = ResourceName::topic($topic, $this->config->fifo());
            $topicArn = ResourceName::topicArn($this->config, $topic);
            $attributes = $this->findTopicAttributesOrFail($physicalTopic, $topicArn);

            $this->ensureTopicIsCompatible($physicalTopic, $attributes);

            if ($this->subscriptionsFor($topicArn) !== []) {
                throw TopologyException::topicInUse('AWS SNS', $physicalTopic, 'subscriptions');
            }

            $this->deleteTopicIfPresent($topicArn);
        } catch (ConfigurationException|TopologyException $exception) {
            throw $exception;
        } catch (Throwable $exception) {
            throw TopologyException::operationFailed('AWS', "deleting SNS topic [$topic]", $exception);
        }
    }

    /**
     * @param  list<Subscription>  $subscriptions
     */
    private function buildPlan(array $subscriptions, string $ownershipPrefix): PendingTopology
    {
        $queueUrls = $this->ownedQueueUrls($ownershipPrefix);
        $plan = new PendingTopology($this->sns, $this->sqs);

        foreach ($subscriptions as $subscription) {
            $this->planSubscription($plan, $subscription, $ownershipPrefix, $queueUrls);
        }

        if ($plan->createsResources()) {
            $this->ensureCallerMatchesOwningAccount();
        }

        return $plan;
    }

    /**
     * @param  array<string, string>  $queueUrls
     */
    private function planSubscription(
        PendingTopology $plan,
        Subscription $subscription,
        string $ownershipPrefix,
        array $queueUrls,
    ): void {
        $topicName = ResourceName::topic($subscription->topic(), $this->config->fifo());
        $topicArn = ResourceName::topicArn($this->config, $subscription->topic());
        $queueName = ResourceName::queue(
            $ownershipPrefix,
            $subscription->name(),
            $this->config->fifo(),
        );
        $otherQueueName = ResourceName::queue(
            $ownershipPrefix,
            $subscription->name(),
            ! $this->config->fifo(),
        );
        $queueArn = ResourceName::queueArn($this->config, $queueName);

        $this->ensureOtherQueueTypeIsAbsent($queueUrls, $queueName, $otherQueueName);
        $this->planTopic($plan, $topicName, $topicArn);
        $this->planQueue($plan, $queueUrls[$queueName] ?? null, $queueName, $queueArn, $topicArn);
        $this->planRoute($plan, $topicArn, $queueName, $queueArn);
    }

    /**
     * @param  array<string, string>  $queueUrls
     */
    private function ensureOtherQueueTypeIsAbsent(
        array $queueUrls,
        string $expectedQueueName,
        string $otherQueueName,
    ): void {
        if (isset($queueUrls[$otherQueueName])) {
            throw TopologyException::conflictingSqsQueueType($otherQueueName, $expectedQueueName);
        }
    }

    private function planTopic(
        PendingTopology $plan,
        string $topicName,
        string $topicArn,
    ): void {
        if ($plan->hasInspectedTopic($topicArn)) {
            return;
        }

        $attributes = $this->findTopicAttributes($topicArn);

        if ($attributes === null) {
            $plan->addTopic($topicName, $topicArn, $this->topicCreationAttributes());
            $plan->rememberTopicSubscriptions($topicArn, []);

            return;
        }

        $this->ensureTopicIsCompatible($topicName, $attributes);
        $plan->rememberTopicSubscriptions($topicArn, $this->subscriptionsFor($topicArn));
    }

    private function planQueue(
        PendingTopology $plan,
        ?string $queueUrl,
        string $queueName,
        string $queueArn,
        string $topicArn,
    ): void {
        if ($queueUrl === null) {
            $policy = $this->queuePolicy->withRoute($queueName, null, $queueArn, $topicArn);

            $plan->addQueue(
                $queueName,
                [
                    ...$this->queueCreationAttributes(),
                    'Policy' => $policy,
                ],
            );

            return;
        }

        $attributes = $this->queueAttributes($queueUrl);
        $this->ensureQueueArnMatches($queueName, $queueArn, $attributes);
        $this->ensureQueueIsCompatible($queueName, $attributes);
        $updates = [];
        $visibilityTimeout = (string) $this->config->visibilityTimeout();

        if (($attributes['VisibilityTimeout'] ?? null) !== $visibilityTimeout) {
            $updates['VisibilityTimeout'] = $visibilityTimeout;
        }

        $existingPolicy = $attributes['Policy'] ?? null;
        $updatedPolicy = $this->queuePolicy->withRoute(
            $queueName,
            $existingPolicy,
            $queueArn,
            $topicArn,
        );

        if ($updatedPolicy !== $existingPolicy) {
            $updates['Policy'] = $updatedPolicy;
        }

        if ($updates === []) {
            return;
        }

        $plan->updateQueue($queueUrl, $updates);
    }

    /**
     * @param  array<string, string>  $attributes
     */
    private function ensureQueueArnMatches(
        string $queueName,
        string $expectedArn,
        array $attributes,
    ): void {
        if ($this->queueArn($queueName, $attributes) !== $expectedArn) {
            throw TopologyException::incompatibleSqsQueueArn($queueName, $expectedArn);
        }
    }

    private function planRoute(
        PendingTopology $plan,
        string $topicArn,
        string $queueName,
        string $queueArn,
    ): void {
        if ($this->hasRawSubscription($plan->subscriptionsFor($topicArn), $queueName, $queueArn)) {
            return;
        }

        $plan->addSubscription($topicArn, $queueArn);
    }

    /**
     * @return array<string, string>
     */
    private function topicCreationAttributes(): array
    {
        if (! $this->config->fifo()) {
            return [];
        }

        return self::FIFO_TOPIC_ATTRIBUTES;
    }

    /**
     * @return array<string, string>
     */
    private function queueCreationAttributes(): array
    {
        return [
            ...($this->config->fifo() ? self::FIFO_QUEUE_ATTRIBUTES : []),
            'VisibilityTimeout' => (string) $this->config->visibilityTimeout(),
        ];
    }

    /**
     * @param  array<string, string>  $attributes
     */
    private function ensureTopicIsCompatible(string $topic, array $attributes): void
    {
        if (! $this->config->fifo()) {
            return;
        }

        foreach (self::FIFO_TOPIC_ATTRIBUTES as $setting => $required) {
            if (($attributes[$setting] ?? null) !== $required) {
                throw TopologyException::incompatibleSnsTopicSetting($topic, $setting, $required);
            }
        }
    }

    /**
     * @param  array<string, string>  $attributes
     */
    private function ensureQueueIsCompatible(string $queue, array $attributes): void
    {
        if (! $this->config->fifo()) {
            return;
        }

        foreach (self::FIFO_QUEUE_ATTRIBUTES as $setting => $required) {
            if (($attributes[$setting] ?? null) !== $required) {
                throw TopologyException::incompatibleSqsQueueSetting($queue, $setting, $required);
            }
        }
    }

    private function ensureCallerMatchesOwningAccount(): void
    {
        $account = $this->sts->getCallerIdentity()->get('Account');

        if (! is_string($account) || $account !== $this->config->accountId()) {
            $reportedAccount = is_string($account) ? $account : 'unknown';

            throw TopologyException::awsAccountMismatch($this->config->accountId(), $reportedAccount);
        }
    }

    /**
     * @return array<string, string>
     */
    private function findTopicAttributesOrFail(string $topic, string $topicArn): array
    {
        $attributes = $this->findTopicAttributes($topicArn);

        if ($attributes === null) {
            throw TopologyException::topicNotFound('AWS SNS', $topic);
        }

        return $attributes;
    }

    /**
     * @return array<string, string>|null
     */
    private function findTopicAttributes(string $topicArn): ?array
    {
        try {
            $attributes = $this->sns->getTopicAttributes([
                'TopicArn' => $topicArn,
            ])->get('Attributes');
        } catch (AwsException $exception) {
            if ($this->isNotFound($exception)) {
                return null;
            }

            throw $exception;
        }

        return $this->stringMap($attributes);
    }

    /**
     * @return array<string, string>
     */
    private function queueAttributes(string $queueUrl): array
    {
        return $this->stringMap($this->sqs->getQueueAttributes([
            'QueueUrl' => $queueUrl,
            'AttributeNames' => ['All'],
        ])->get('Attributes'));
    }

    /**
     * @return array<string, string>
     */
    private function ownedQueueUrls(string $ownershipPrefix): array
    {
        $owned = [];
        $namespace = "$ownershipPrefix--";

        $pages = $this->sqs->getPaginator('ListQueues', [
            'QueueNamePrefix' => $namespace,
            'MaxResults' => 1000,
        ]);

        foreach ($pages as $result) {
            foreach ($this->stringList($result->get('QueueUrls')) as $queueUrl) {
                $queueName = $this->queueNameFromUrl($queueUrl);

                if (str_starts_with($queueName, $namespace)) {
                    $owned[$queueName] = $queueUrl;
                }
            }
        }

        return $owned;
    }

    private function matchesConfiguredQueueType(string $queueName): bool
    {
        return str_ends_with($queueName, '.fifo') === $this->config->fifo();
    }

    private function queueNameFromUrl(string $queueUrl): string
    {
        $path = parse_url($queueUrl, PHP_URL_PATH);

        return is_string($path) ? rawurldecode(basename($path)) : '';
    }

    /**
     * @return array<string, string>|null
     */
    private function findQueueAttributes(string $queueUrl): ?array
    {
        try {
            return $this->queueAttributes($queueUrl);
        } catch (AwsException $exception) {
            if ($this->isNonExistentQueue($exception)) {
                return null;
            }

            throw $exception;
        }
    }

    private function findQueueUrl(string $queueName): ?string
    {
        try {
            return $this->queueUrl($queueName);
        } catch (AwsException $exception) {
            if ($this->isNonExistentQueue($exception)) {
                return null;
            }

            throw $exception;
        }
    }

    private function queueUrl(string $queueName): string
    {
        $queueUrl = $this->sqs->getQueueUrl([
            'QueueName' => $queueName,
            'QueueOwnerAWSAccountId' => $this->config->accountId(),
        ])->get('QueueUrl');

        if (! is_string($queueUrl) || $queueUrl === '') {
            throw TopologyException::missingSqsQueueUrl($queueName);
        }

        return $queueUrl;
    }

    /**
     * @param  array<string, string>  $attributes
     */
    private function queueArn(string $queue, array $attributes): string
    {
        $queueArn = $attributes['QueueArn'] ?? null;

        if (! is_string($queueArn) || $queueArn === '') {
            throw TopologyException::missingSqsQueueArn($queue);
        }

        return $queueArn;
    }

    /**
     * @return list<array<string, mixed>>
     */
    private function subscriptionsFor(string $topicArn): array
    {
        $subscriptions = [];

        $pages = $this->sns->getPaginator('ListSubscriptionsByTopic', [
            'TopicArn' => $topicArn,
        ]);

        foreach ($pages as $result) {
            foreach ($this->arrayList($result->get('Subscriptions')) as $subscription) {
                $subscriptions[] = $this->stringKeyedArray($subscription);
            }
        }

        return $subscriptions;
    }

    /**
     * @param  list<array<string, mixed>>  $subscriptions
     */
    private function hasRawSubscription(
        array $subscriptions,
        string $queueName,
        string $queueArn,
    ): bool {
        foreach ($subscriptions as $subscription) {
            if (! $this->isQueueSubscription($subscription, $queueArn)) {
                continue;
            }

            $subscriptionArn = $this->subscriptionArnOrFail($queueName, $subscription);
            $attributes = $this->sns->getSubscriptionAttributes([
                'SubscriptionArn' => $subscriptionArn,
            ])->get('Attributes');
            $attributes = $this->stringMap($attributes);

            if (($attributes['RawMessageDelivery'] ?? null) !== 'true') {
                throw TopologyException::snsSubscriptionRequiresRawDelivery($queueName);
            }

            return true;
        }

        return false;
    }

    /**
     * @param  array<string, mixed>  $subscription
     */
    private function subscriptionArnOrFail(string $queueName, array $subscription): string
    {
        $subscriptionArn = $subscription['SubscriptionArn'] ?? null;

        if (! is_string($subscriptionArn) || ! str_starts_with($subscriptionArn, 'arn:')) {
            throw TopologyException::snsSubscriptionRequiresRawDelivery($queueName);
        }

        return $subscriptionArn;
    }

    /**
     * @param  array<string, mixed>  $subscription
     */
    private function subscriptionArnForQueue(array $subscription, string $queueArn): ?string
    {
        if (! $this->isQueueSubscription($subscription, $queueArn)) {
            return null;
        }

        $subscriptionArn = $subscription['SubscriptionArn'] ?? null;

        if (! is_string($subscriptionArn)) {
            return null;
        }

        return str_starts_with($subscriptionArn, 'arn:') ? $subscriptionArn : null;
    }

    /**
     * @param  array<string, mixed>  $subscription
     */
    private function isQueueSubscription(array $subscription, string $queueArn): bool
    {
        return ($subscription['Protocol'] ?? null) === 'sqs'
            && ($subscription['Endpoint'] ?? null) === $queueArn;
    }

    private function unsubscribeQueue(string $topicArn, string $queueArn): void
    {
        try {
            $subscriptions = $this->subscriptionsFor($topicArn);
        } catch (AwsException $exception) {
            if ($this->isNotFound($exception)) {
                return;
            }

            throw $exception;
        }

        foreach ($subscriptions as $subscription) {
            $subscriptionArn = $this->subscriptionArnForQueue($subscription, $queueArn);

            if ($subscriptionArn === null) {
                continue;
            }

            try {
                $this->sns->unsubscribe(['SubscriptionArn' => $subscriptionArn]);
            } catch (AwsException $exception) {
                if (! $this->isNotFound($exception)) {
                    throw $exception;
                }
            }
        }
    }

    private function deleteQueueIfPresent(string $queueUrl): void
    {
        try {
            $this->sqs->deleteQueue(['QueueUrl' => $queueUrl]);
        } catch (AwsException $exception) {
            if (! $this->isNonExistentQueue($exception)) {
                throw $exception;
            }
        }
    }

    private function deleteTopicIfPresent(string $topicArn): void
    {
        try {
            $this->sns->deleteTopic(['TopicArn' => $topicArn]);
        } catch (AwsException $exception) {
            if (! $this->isNotFound($exception)) {
                throw $exception;
            }
        }
    }

    private function isNonExistentQueue(AwsException $exception): bool
    {
        return in_array(
            $exception->getAwsErrorCode(),
            ['AWS.SimpleQueueService.NonExistentQueue', 'QueueDoesNotExist'],
            true,
        );
    }

    private function isNotFound(AwsException $exception): bool
    {
        return $exception->getStatusCode() === 404
            || str_contains((string) $exception->getAwsErrorCode(), 'NotFound');
    }

    /**
     * @return list<string>
     */
    private function stringList(mixed $value): array
    {
        if (! is_array($value)) {
            return [];
        }

        return array_values(array_filter($value, is_string(...)));
    }

    /**
     * @return list<array<mixed, mixed>>
     */
    private function arrayList(mixed $value): array
    {
        if (! is_array($value)) {
            return [];
        }

        return array_values(array_filter($value, is_array(...)));
    }

    /**
     * @return array<string, string>
     */
    private function stringMap(mixed $value): array
    {
        if (! is_array($value)) {
            return [];
        }

        return array_filter(
            $value,
            static fn (mixed $item, mixed $key): bool => is_string($key) && is_string($item),
            ARRAY_FILTER_USE_BOTH,
        );
    }

    /**
     * @param  array<mixed, mixed>  $value
     * @return array<string, mixed>
     */
    private function stringKeyedArray(array $value): array
    {
        $normalized = [];

        foreach ($value as $key => $item) {
            if (is_string($key)) {
                $normalized[$key] = $item;
            }
        }

        return $normalized;
    }
}
