<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Console;

use Illuminate\Console\Command;
use Illuminate\Contracts\Debug\ExceptionHandler;
use RuntimeException;
use Spoolrail\Spoolrail\Outbox\OutboxAssignment;
use Spoolrail\Spoolrail\Outbox\OutboxDispatcher;
use Spoolrail\Spoolrail\Outbox\PublishOutbox;
use Symfony\Component\Console\Output\ConsoleOutputInterface;
use Symfony\Component\Console\Output\OutputInterface;
use Throwable;

class PublishLanesCommand extends Command
{
    protected $signature = 'spoolrail:publish-lanes';

    protected $description = 'Publish assigned Spoolrail outbox lanes';

    protected $hidden = true;

    public function handle(
        PublishOutbox $publisher,
        ExceptionHandler $exceptions,
    ): int {
        try {
            $assignment = $this->readAssignment();

            $this->trap(
                fn (): array => [SIGINT, SIGTERM, SIGQUIT],
                fn () => $publisher->stop(),
            );

            return $publisher($assignment)
                ? self::SUCCESS
                : OutboxDispatcher::REPORTED_FAILURE_EXIT_CODE;
        } catch (Throwable $exception) {
            $this->writeError($exception);

            try {
                $exceptions->report($exception);
            } catch (Throwable) {
                return self::FAILURE;
            }

            return OutboxDispatcher::REPORTED_FAILURE_EXIT_CODE;
        }
    }

    protected function readAssignment(): OutboxAssignment
    {
        $input = file_get_contents('php://stdin');

        if ($input === false) {
            throw new RuntimeException('Spoolrail could not read the outbox worker assignment.');
        }

        return OutboxAssignment::fromJson($input);
    }

    private function writeError(Throwable $exception): void
    {
        $message = $exception->getMessage();

        if ($message === '') {
            $message = $exception::class;
        }

        $output = $this->output->getOutput();
        $errorOutput = $output instanceof ConsoleOutputInterface ? $output->getErrorOutput() : $output;
        $errorOutput->writeln($message, OutputInterface::OUTPUT_RAW);
    }
}
