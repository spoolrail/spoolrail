<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Console;

use Illuminate\Console\Command;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Spoolrail\Spoolrail\Console\Concerns\RendersSpoolrailErrors;
use Spoolrail\Spoolrail\Exceptions\SpoolrailException;
use Spoolrail\Spoolrail\Subscriptions\TerminationSignal;

class TerminateCommand extends Command
{
    use RendersSpoolrailErrors;

    protected $signature = 'spoolrail:terminate';

    protected $description = 'Terminate Spoolrail consumers on this host so they can be restarted';

    public function handle(
        TerminationSignal $signal,
        ExceptionHandler $exceptions,
    ): int {
        try {
            $signal->broadcast();
        } catch (SpoolrailException $exception) {
            $this->reportAndRenderSpoolrailError($exceptions, $exception);

            return self::FAILURE;
        }

        $this->components->info('Signaling Spoolrail consumers on this host to terminate.');

        return self::SUCCESS;
    }
}
