<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Console\Concerns;

use Illuminate\Contracts\Debug\ExceptionHandler;
use Spoolrail\Spoolrail\Exceptions\SpoolrailException;
use Spoolrail\Spoolrail\Exceptions\TopologyException;
use Throwable;

/** @internal */
trait RendersSpoolrailErrors
{
    protected function renderSpoolrailError(SpoolrailException $exception): void
    {
        if ($this->output->isVerbose()) {
            throw $exception;
        }

        if ($exception instanceof TopologyException && $exception->failuresByConnection !== []) {
            $this->components->error('Spoolrail topology preflight failed.');

            foreach ($exception->failuresByConnection as $connectionName => $failure) {
                $this->components->error("[$connectionName] {$this->formatSpoolrailError($failure)}");
            }

            return;
        }

        $this->components->error($this->formatSpoolrailError($exception));
    }

    protected function reportAndRenderSpoolrailError(
        ExceptionHandler $exceptions,
        SpoolrailException $exception,
    ): void {
        if ($this->output->isVerbose()) {
            throw $exception;
        }

        try {
            $exceptions->report($exception);
        } catch (Throwable) {
            // Reporting failures must not mask the rendered CLI error.
        }

        $this->renderSpoolrailError($exception);
    }

    private function formatSpoolrailError(Throwable $exception): string
    {
        $messages = [];
        $current = $exception;

        while ($current instanceof Throwable) {
            $message = trim($current->getMessage());

            if ($message !== '' && ! in_array($message, $messages, true)) {
                $messages[] = $message;
            }

            $current = $current->getPrevious();
        }

        if ($messages === []) {
            return $exception::class;
        }

        $primary = array_shift($messages);

        if ($messages === []) {
            return $primary;
        }

        return "$primary (".implode(' -> ', $messages).')';
    }
}
