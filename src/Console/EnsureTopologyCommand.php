<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Console;

use Illuminate\Console\Command;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Spoolrail\Spoolrail\Console\Concerns\RendersSpoolrailErrors;
use Spoolrail\Spoolrail\Exceptions\SpoolrailException;
use Spoolrail\Spoolrail\Topology\SyncTopology;

class EnsureTopologyCommand extends Command
{
    use RendersSpoolrailErrors;

    protected $signature = 'spoolrail:ensure-topology';

    protected $description = 'Validate and create declared Spoolrail topology';

    public function handle(
        SyncTopology $syncTopology,
        ExceptionHandler $exceptions,
    ): int {
        try {
            $result = $syncTopology();
        } catch (SpoolrailException $exception) {
            $this->reportAndRenderSpoolrailError($exceptions, $exception);

            return self::FAILURE;
        }

        foreach ($result->syncedConnectionNames as $connectionName) {
            $this->components->info("Synchronized topology for connection [$connectionName].");
        }

        foreach ($result->unmanagedConnectionNames as $connectionName) {
            $this->components->warn("Connection [$connectionName] has no package-managed topology and was not changed.");
        }

        return self::SUCCESS;
    }
}
