<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Topology;

use Spoolrail\Spoolrail\Contracts\CanManageTopology;

readonly class SubscriptionPruningPlan
{
    /**
     * @param  list<string>  $resourceNames
     */
    public function __construct(
        private CanManageTopology $topology,
        public string $ownershipPrefix,
        public array $resourceNames,
        public bool $hasDeclaredSubscriptions = true,
        public bool $hasProtectedSubscriptions = true,
    ) {}

    public function apply(): void
    {
        foreach ($this->resourceNames as $resourceName) {
            $this->topology->deleteSubscription($resourceName);
        }
    }
}
