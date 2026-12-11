<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Topology;

use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\TopologyException;
use Spoolrail\Spoolrail\SpoolrailManager;

class DeleteTopic
{
    public function __construct(
        private SpoolrailManager $manager,
    ) {}

    public function __invoke(string $connectionName, string $topic): void
    {
        if (! LogicalName::isValidTopic($topic)) {
            throw ConfigurationException::invalidTopic($topic);
        }

        $topology = $this->manager->connection($connectionName)->topology()
            ?? throw TopologyException::unsupportedConnection($connectionName);

        $topology->deleteTopic($topic);
    }
}
