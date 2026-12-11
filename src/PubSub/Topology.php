<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\PubSub;

use Google\Cloud\Core\Exception\NotFoundException;
use Google\Cloud\Core\Exception\ServiceException;
use Google\Cloud\PubSub\PubSubClient;
use Google\Cloud\PubSub\Topic;
use Google\Rpc\Code;
use Spoolrail\Spoolrail\Contracts\CanManageTopology;
use Spoolrail\Spoolrail\Contracts\TopologyPlan;
use Spoolrail\Spoolrail\Exceptions\TopologyException;
use Spoolrail\Spoolrail\Subscriptions\Subscription;
use Throwable;

class Topology implements CanManageTopology
{
    public function __construct(
        private ConnectionConfig $config,
        private PubSubClient $client,
    ) {}

    public static function isRetryable(ServiceException $exception): bool
    {
        return in_array($exception->getCode(), [
            Code::CANCELLED,
            Code::UNKNOWN,
            Code::DEADLINE_EXCEEDED,
            Code::RESOURCE_EXHAUSTED,
            Code::ABORTED,
            Code::INTERNAL,
            Code::UNAVAILABLE,
        ], true);
    }

    /**
     * @param  list<Subscription>  $subscriptions
     */
    public function planSync(array $subscriptions, string $ownershipPrefix): TopologyPlan
    {
        try {
            return $this->buildPlan($subscriptions, $ownershipPrefix);
        } catch (TopologyException $exception) {
            throw $exception;
        } catch (ServiceException $exception) {
            throw TopologyException::operationFailed(
                'Google Pub/Sub',
                'planning synchronization',
                $exception,
                retryable: self::isRetryable($exception),
            );
        } catch (Throwable $exception) {
            throw TopologyException::operationFailed('Google Pub/Sub', 'planning synchronization', $exception);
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
            $declared = array_map(
                static fn (Subscription $subscription): string => ResourceName::subscription(
                    $ownershipPrefix,
                    $subscription->name(),
                ),
                $subscriptions,
            );
            $owned = $this->ownedSubscriptionResourceNames($ownershipPrefix);
            $undeclared = array_values(array_diff($owned, $declared));

            sort($undeclared);

            return $undeclared;
        } catch (TopologyException $exception) {
            throw $exception;
        } catch (Throwable $exception) {
            throw TopologyException::operationFailed(
                'Google Pub/Sub',
                'listing application-owned subscriptions',
                $exception,
            );
        }
    }

    public function deleteSubscription(string $physicalName): void
    {
        try {
            $this->client->subscription($physicalName)->delete();
        } catch (NotFoundException $exception) {
            if ($exception->getCode() === Code::NOT_FOUND) {
                return;
            }

            throw TopologyException::operationFailed(
                'Google Pub/Sub',
                "deleting subscription [$physicalName]",
                $exception,
            );
        } catch (Throwable $exception) {
            throw TopologyException::operationFailed(
                'Google Pub/Sub',
                "deleting subscription [$physicalName]",
                $exception,
            );
        }
    }

    public function deleteTopic(string $topic): void
    {
        $physicalTopic = ResourceName::topic($topic);
        $nativeTopic = $this->client->topic($physicalTopic);

        try {
            $nativeTopic->info();
        } catch (NotFoundException $exception) {
            if ($exception->getCode() === Code::NOT_FOUND) {
                throw TopologyException::topicNotFound('Google Pub/Sub', $physicalTopic);
            }

            throw TopologyException::operationFailed(
                'Google Pub/Sub',
                "reading topic [$physicalTopic]",
                $exception,
            );
        } catch (Throwable $exception) {
            throw TopologyException::operationFailed(
                'Google Pub/Sub',
                "reading topic [$physicalTopic]",
                $exception,
            );
        }

        try {
            foreach ($nativeTopic->subscriptions(['resultLimit' => 1]) as $subscription) {
                throw TopologyException::topicInUse('Google Pub/Sub', $physicalTopic, 'subscriptions');
            }
        } catch (TopologyException $exception) {
            throw $exception;
        } catch (Throwable $exception) {
            throw TopologyException::operationFailed(
                'Google Pub/Sub',
                "deleting topic [$physicalTopic]",
                $exception,
            );
        }

        try {
            $nativeTopic->delete();
        } catch (NotFoundException $exception) {
            if ($exception->getCode() === Code::NOT_FOUND) {
                return;
            }

            throw TopologyException::operationFailed(
                'Google Pub/Sub',
                "deleting topic [$physicalTopic]",
                $exception,
            );
        } catch (Throwable $exception) {
            throw TopologyException::operationFailed(
                'Google Pub/Sub',
                "deleting topic [$physicalTopic]",
                $exception,
            );
        }
    }

    /**
     * @param  list<Subscription>  $subscriptions
     */
    private function buildPlan(array $subscriptions, string $ownershipPrefix): PendingTopology
    {
        $plan = new PendingTopology;
        $topics = [];

        foreach ($subscriptions as $subscription) {
            $topicName = ResourceName::topic($subscription->topic());

            if (! isset($topics[$topicName])) {
                $topics[$topicName] = $this->planTopic($plan, $topicName);
            }

            $this->planSubscription(
                $plan,
                $subscription,
                $ownershipPrefix,
                $topicName,
            );
        }

        return $plan;
    }

    private function planTopic(PendingTopology $plan, string $topicName): Topic
    {
        $topic = $this->client->topic($topicName);

        try {
            $topic->info();
        } catch (NotFoundException $exception) {
            if ($exception->getCode() !== Code::NOT_FOUND) {
                throw $exception;
            }

            $plan->addTopic($topic);
        }

        return $topic;
    }

    private function planSubscription(
        PendingTopology $plan,
        Subscription $subscription,
        string $ownershipPrefix,
        string $topicName,
    ): void {
        $physicalName = ResourceName::subscription(
            $ownershipPrefix,
            $subscription->name(),
        );
        $native = $this->client->subscription($physicalName, $topicName);

        try {
            $info = $native->info();
        } catch (NotFoundException $exception) {
            if ($exception->getCode() !== Code::NOT_FOUND) {
                throw $exception;
            }

            $plan->addSubscription(
                $native,
                $this->config->messageOrdering(),
                $this->config->exactlyOnce(),
                $this->config->acknowledgmentDeadline(),
            );

            return;
        }

        $this->ensureSubscriptionIsCompatible($physicalName, $topicName, $info);

        $updates = [];
        $exactlyOnce = ($info['enableExactlyOnceDelivery'] ?? false) === true;

        if ($exactlyOnce !== $this->config->exactlyOnce()) {
            $updates['enableExactlyOnceDelivery'] = $this->config->exactlyOnce();
        }

        if (($info['ackDeadlineSeconds'] ?? 10) !== $this->config->acknowledgmentDeadline()) {
            $updates['ackDeadlineSeconds'] = $this->config->acknowledgmentDeadline();
        }

        if ($updates !== []) {
            $plan->updateSubscription($native, $updates);
        }
    }

    /**
     * @param  array<array-key, mixed>  $info
     */
    private function ensureSubscriptionIsCompatible(
        string $subscription,
        string $topic,
        array $info,
    ): void {
        $expectedTopic = ResourceName::topicPath($this->config->projectId(), $topic);

        if (($info['topic'] ?? null) !== $expectedTopic) {
            throw TopologyException::pubSubSubscriptionTopicMismatch($subscription, $expectedTopic);
        }

        if ($this->hasNonPullDelivery($info)) {
            throw TopologyException::pubSubSubscriptionMustUsePullDelivery($subscription);
        }

        $messageOrdering = ($info['enableMessageOrdering'] ?? false) === true;

        if ($messageOrdering !== $this->config->messageOrdering()) {
            throw TopologyException::pubSubSubscriptionMessageOrderingMismatch(
                $subscription,
                $messageOrdering,
                $this->config->messageOrdering(),
            );
        }
    }

    /**
     * @param  array<array-key, mixed>  $info
     */
    private function hasNonPullDelivery(array $info): bool
    {
        $pushConfig = $info['pushConfig'] ?? null;

        if (is_array($pushConfig) && ($pushConfig['pushEndpoint'] ?? '') !== '') {
            return true;
        }

        foreach (['bigqueryConfig', 'cloudStorageConfig', 'bigtableConfig'] as $config) {
            if (isset($info[$config]) && is_array($info[$config]) && $info[$config] !== []) {
                return true;
            }
        }

        return ($info['detached'] ?? false) === true;
    }

    /**
     * @return list<string>
     */
    private function ownedSubscriptionResourceNames(string $ownershipPrefix): array
    {
        $owned = [];
        $namespace = "$ownershipPrefix--";

        foreach ($this->client->subscriptions() as $subscription) {
            $physicalName = ResourceName::subscriptionId((string) $subscription->name());

            if ($physicalName !== null && str_starts_with($physicalName, $namespace)) {
                $owned[] = $physicalName;
            }
        }

        return $owned;
    }
}
