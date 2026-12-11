<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Subscriptions;

use Closure;
use Illuminate\Contracts\Foundation\Application;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Symfony\Component\Process\Process;

/** @internal */
class StartConsumerProcess
{
    private string $artisan;

    public function __construct(Application $app, ?string $artisan = null)
    {
        $this->artisan = $artisan ?? $app->basePath('artisan');
    }

    public function ensureSupported(): void
    {
        if (! function_exists('proc_open')) {
            throw ConfigurationException::unsupportedProcessRuntime('the [proc_open] function is unavailable.');
        }

        if (! function_exists('pcntl_signal')) {
            throw ConfigurationException::unsupportedProcessRuntime('the PCNTL extension is unavailable.');
        }

        if (! is_file($this->artisan)) {
            throw ConfigurationException::unsupportedProcessRuntime("the Artisan entrypoint [$this->artisan] does not exist.");
        }
    }

    /**
     * @param  non-empty-list<string>  $subscriptionNames
     * @param  Closure(string, string): void  $writeOutput
     */
    public function __invoke(array $subscriptionNames, Closure $writeOutput): ConsumerProcess
    {
        $process = new ConsumerProcess(
            $subscriptionNames,
            new Process([
                PHP_BINARY,
                $this->artisan,
                'spoolrail:consume',
                ...$subscriptionNames,
            ], timeout: null),
        );
        $process->start($writeOutput);

        return $process;
    }
}
