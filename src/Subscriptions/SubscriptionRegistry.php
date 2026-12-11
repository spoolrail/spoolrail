<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Subscriptions;

use ReflectionClass;
use ReflectionException;
use Spoolrail\Spoolrail\Contracts\MessageHandler;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Topology\LogicalName;

class SubscriptionRegistry
{
    /** @var array<string, Subscription> */
    private array $subscriptions = [];

    /** @var array<string, string> */
    private array $drainTargets = [];

    /**
     * @param  class-string  $handler
     *
     * @throws ConfigurationException
     * @throws ReflectionException
     */
    public function subscribe(string $topic, string $name, string $handler): Subscription
    {
        if (! LogicalName::isValidTopic($topic)) {
            throw ConfigurationException::invalidSubscriptionTopic($topic);
        }

        if (! LogicalName::isValidSubscription($name)) {
            throw ConfigurationException::invalidSubscriptionName($name);
        }

        $handler = $this->requireConcreteHandler($handler);
        $this->ensureNameIsAvailable($name);

        return $this->subscriptions[$name] = new Subscription(
            $topic,
            $name,
            $handler,
            function (string $formerName) use ($name): void {
                $this->registerDrainTarget($formerName, $name);
            },
        );
    }

    public function findOrFail(string $name): Subscription
    {
        return $this->subscriptions[$name]
            ?? throw ConfigurationException::subscriptionNotRegistered($name);
    }

    public function findForQueuedMessage(string $name): ?Subscription
    {
        return $this->subscriptions[$this->drainTargets[$name] ?? $name] ?? null;
    }

    public function resolveForQueuedMessage(string $name): Subscription
    {
        return $this->findForQueuedMessage($name)
            ?? throw ConfigurationException::subscriptionNotRegistered($this->drainTargets[$name] ?? $name);
    }

    /**
     * @return list<Subscription>
     */
    public function all(): array
    {
        return array_values($this->subscriptions);
    }

    /**
     * @param  class-string  $handler
     * @return class-string<MessageHandler>
     *
     * @throws ReflectionException
     */
    private function requireConcreteHandler(string $handler): string
    {
        if (! is_a($handler, MessageHandler::class, true) || ! new ReflectionClass($handler)->isInstantiable()) {
            throw ConfigurationException::invalidSubscriptionHandler($handler);
        }

        return $handler;
    }

    private function ensureNameIsAvailable(string $name): void
    {
        if (isset($this->subscriptions[$name]) || isset($this->drainTargets[$name])) {
            throw ConfigurationException::subscriptionAlreadyRegistered($name);
        }
    }

    private function registerDrainTarget(string $formerName, string $activeName): void
    {
        $this->ensureNameIsAvailable($formerName);

        $this->drainTargets[$formerName] = $activeName;
    }
}
