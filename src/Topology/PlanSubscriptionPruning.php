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
        $protectedSubscriptions = $retiredPrefix === null
            ? $this->protectedSubscriptions($connectionName)
            : [];

        return new SubscriptionPruningPlan(
            $topology,
            $targetPrefix,
            $topology->undeclaredSubscriptionResourceNames(
                $protectedSubscriptions,
                $targetPrefix,
            ),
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
     * @return list<Subscription>
     */
    private function protectedSubscriptions(string $connectionName): array
    {
        $defaultConnectionName = $this->manager->defaultConnectionName();
        $allSubscriptions = $this->subscriptions->all();
        $connectionSubscriptions = array_values(array_filter(
            $allSubscriptions,
            static fn (Subscription $subscription): bool => $subscription->connectionName($defaultConnectionName) === $connectionName,
        ));

        if ($connectionSubscriptions === []) {
            throw TopologyException::cannotPruneWithoutDeclaredSubscriptions($connectionName);
        }

        if (count($connectionSubscriptions) === count($allSubscriptions)) {
            return $connectionSubscriptions;
        }

        $driverName = $this->manager->driverName($connectionName);
        $driverNamesByConnection = [$connectionName => $driverName];

        return array_values(array_filter(
            $allSubscriptions,
            function (Subscription $subscription) use ($defaultConnectionName, $driverName, &$driverNamesByConnection): bool {
                $subscriptionConnection = $subscription->connectionName($defaultConnectionName);
                $driverNamesByConnection[$subscriptionConnection] ??= $this->manager->driverName($subscriptionConnection);

                return $driverNamesByConnection[$subscriptionConnection] === $driverName;
            },
        ));
    }
}
