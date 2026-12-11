<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Console;

use Illuminate\Console\Command;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Spoolrail\Spoolrail\Console\Concerns\RendersSpoolrailErrors;
use Spoolrail\Spoolrail\Exceptions\SpoolrailException;
use Spoolrail\Spoolrail\Outbox\OutboxDispatcher;

class PublishCommand extends Command
{
    use RendersSpoolrailErrors;

    protected $signature = 'spoolrail:publish';

    protected $description = 'Publish committed Spoolrail outbox messages';

    public function handle(
        OutboxDispatcher $dispatcher,
        ExceptionHandler $exceptions,
    ): int {
        $this->trap(
            fn (): array => [SIGINT, SIGTERM, SIGQUIT],
            fn (int $signal) => $dispatcher->stop($signal),
        );

        try {
            $succeeded = $dispatcher(
                fn (string $output) => $this->output->write($output),
            );
        } catch (SpoolrailException $exception) {
            $this->reportAndRenderSpoolrailError($exceptions, $exception);

            return self::FAILURE;
        }

        if (! $succeeded) {
            $this->components->error('One or more Spoolrail outbox publications failed.');

            return self::FAILURE;
        }

        return self::SUCCESS;
    }
}
