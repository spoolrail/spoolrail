<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Console;

use Illuminate\Console\Command;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Spoolrail\Spoolrail\Console\Concerns\RendersSpoolrailErrors;
use Spoolrail\Spoolrail\Exceptions\SpoolrailException;
use Spoolrail\Spoolrail\Exceptions\TopologyException;
use Spoolrail\Spoolrail\SpoolrailManager;
use Spoolrail\Spoolrail\Topology\DeleteTopic;

class DeleteTopicCommand extends Command
{
    use RendersSpoolrailErrors;

    protected $signature = 'spoolrail:delete-topic
                            {topic : Logical topic to delete}
                            {--connection= : Spoolrail connection containing the topic}';

    protected $description = 'Delete one unused logical topic without deleting subscriptions';

    public function handle(
        DeleteTopic $deleteTopic,
        SpoolrailManager $manager,
        ExceptionHandler $exceptions,
    ): int {
        $connectionOption = $this->option('connection');

        if (is_string($connectionOption) && trim($connectionOption) === '') {
            $this->components->error('The --connection option must name a Spoolrail connection.');

            return self::FAILURE;
        }

        /** @var string $topic */
        $topic = $this->argument('topic');

        try {
            $connectionName = is_string($connectionOption)
                ? $connectionOption
                : $manager->defaultConnectionName();
            $deleteTopic($connectionName, $topic);
        } catch (TopologyException $exception) {
            $this->reportAndRenderSpoolrailError($exceptions, $exception);

            return self::FAILURE;
        } catch (SpoolrailException $exception) {
            $this->renderSpoolrailError($exception);

            return self::FAILURE;
        }

        $this->components->info("Deleted topic [$topic] from connection [$connectionName].");

        return self::SUCCESS;
    }
}
