<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Topology;

use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\TopologyException;
use Spoolrail\Spoolrail\SpoolrailManager;
use Spoolrail\Spoolrail\Subscriptions\Subscription;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionRegistry;

class PlanSubscriptionPruning
{
    public function __construct(
        private SpoolrailManager $manager,
        private SubscriptionRegistry $subscriptions,
        private OwnershipPrefix $prefix,
    ) {}

    public function __invoke(string $connectionName, ?string $retiredPrefix): SubscriptionPruningPlan
    {
        $topology = $this->manager->connection($connectionName)->topology()
            ?? throw TopologyException::unsupportedConnection($connectionName);

        $targetPrefix = $this->targetPrefix($retiredPrefix);

        if ($retiredPrefix !== null) {
            return new SubscriptionPruningPlan(
                $topology,
                $targetPrefix,
                $topology->undeclaredSubscriptionResourceNames([], $targetPrefix),
                hasDeclaredSubscriptions: false,
                hasProtectedSubscriptions: false,
            );
        }

        [$hasDeclaredSubscriptions, $protectedSubscriptions] = $this->protectedSubscriptions($connectionName);

        return new SubscriptionPruningPlan(
            $topology,
            $targetPrefix,
            $topology->undeclaredSubscriptionResourceNames(
                $protectedSubscriptions,
                $targetPrefix,
            ),
            hasDeclaredSubscriptions: $hasDeclaredSubscriptions,
            hasProtectedSubscriptions: $protectedSubscriptions !== [],
        );
    }

    private function targetPrefix(?string $retiredPrefix): string
    {
        $currentPrefix = $this->prefix->current();

        if ($retiredPrefix === null) {
            return $currentPrefix;
        }

        $targetPrefix = $this->prefix->validateFormer($retiredPrefix);

        if ($targetPrefix === $currentPrefix) {
            throw ConfigurationException::cannotRetireCurrentOwnershipPrefix($currentPrefix);
        }

        return $targetPrefix;
    }

    /**
     * @return array{bool, list<Subscription>}
     */
    private function protectedSubscriptions(string $connectionName): array
    {
        $allSubscriptions = $this->subscriptions->all();

        if ($allSubscriptions === []) {
            return [false, []];
        }

        $defaultConnectionName = $this->manager->defaultConnectionName();
        $connectionSubscriptions = array_values(array_filter(
            $allSubscriptions,
            static fn (Subscription $subscription): bool => $subscription->connectionName($defaultConnectionName) === $connectionName,
        ));

        if (count($connectionSubscriptions) === count($allSubscriptions)) {
            return [true, $connectionSubscriptions];
        }

        $driverName = $this->manager->driverName($connectionName);
        $driverNamesByConnection = [$connectionName => $driverName];

        $protected = array_values(array_filter(
            $allSubscriptions,
            function (Subscription $subscription) use ($defaultConnectionName, $driverName, &$driverNamesByConnection): bool {
                $subscriptionConnection = $subscription->connectionName($defaultConnectionName);
                $driverNamesByConnection[$subscriptionConnection] ??= $this->manager->driverName($subscriptionConnection);

                return $driverNamesByConnection[$subscriptionConnection] === $driverName;
            },
        ));

        return [$connectionSubscriptions !== [], $protected];
    }
}
