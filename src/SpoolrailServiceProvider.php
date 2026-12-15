<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail;

use Illuminate\Contracts\Events\Dispatcher;
use Illuminate\Contracts\Foundation\Application;
use Illuminate\Support\ServiceProvider;
use Override;
use Spoolrail\Spoolrail\Console\ConsumeCommand;
use Spoolrail\Spoolrail\Console\DeleteTopicCommand;
use Spoolrail\Spoolrail\Console\EnsureTopologyCommand;
use Spoolrail\Spoolrail\Console\HandlerCommand;
use Spoolrail\Spoolrail\Console\InstallCommand;
use Spoolrail\Spoolrail\Console\PruneSubscriptionsCommand;
use Spoolrail\Spoolrail\Console\PublishCommand;
use Spoolrail\Spoolrail\Console\PublishLanesCommand;
use Spoolrail\Spoolrail\Console\SpoolrailCommand;
use Spoolrail\Spoolrail\Console\TerminateCommand;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionRegistry;

class SpoolrailServiceProvider extends ServiceProvider
{
    #[Override]
    public function register(): void
    {
        $this->mergeConfigFrom(__DIR__.'/../config/spoolrail.php', 'spoolrail');

        $this->app->singleton(SpoolrailManager::class);
        $this->app->alias(SpoolrailManager::class, 'spoolrail');

        $this->app->singleton(SubscriptionRegistry::class);
    }

    public function boot(): void
    {
        $this->publishes([
            __DIR__.'/../config/spoolrail.php' => config_path('spoolrail.php'),
        ], ['spoolrail-config', 'spoolrail-install']);

        $this->publishes([
            __DIR__.'/Console/stubs/subscription-routes.stub' => base_path('routes/subscriptions.php'),
        ], 'spoolrail-install');

        $this->publishesMigrations([
            __DIR__.'/../database/migrations/0001_01_01_000000_create_outbox_publications_table.php' => database_path('migrations/0001_01_01_000000_create_outbox_publications_table.php'),
        ], 'spoolrail-migrations');

        if ($this->app->runningInConsole()) {
            $this->commands([
                SpoolrailCommand::class,
                ConsumeCommand::class,
                DeleteTopicCommand::class,
                EnsureTopologyCommand::class,
                HandlerCommand::class,
                InstallCommand::class,
                PruneSubscriptionsCommand::class,
                PublishCommand::class,
                PublishLanesCommand::class,
                TerminateCommand::class,
            ]);
        }

        $this->registerOctaneLifecycleListeners();

        $routes = base_path('routes/subscriptions.php');

        if (is_file($routes)) {
            require $routes;
        }
    }

    private function registerOctaneLifecycleListeners(): void
    {
        $events = $this->app->make(Dispatcher::class);
        $app = $this->app;

        $events->listen(
            'Laravel\Octane\Events\WorkerStarting',
            static function (mixed $event = null) use ($app): void {
                self::octaneApplication($event, $app)->make(SpoolrailManager::class);
            },
        );

        $events->listen(
            'Laravel\Octane\Events\WorkerStopping',
            static function (mixed $event = null) use ($app): void {
                $target = self::octaneApplication($event, $app);

                if (! $target->resolved(SpoolrailManager::class)) {
                    return;
                }

                $target->make(SpoolrailManager::class)->forgetConnections();
            },
        );
    }

    private static function octaneApplication(mixed $event, Application $fallback): Application
    {
        if (is_object($event) && property_exists($event, 'app') && $event->app instanceof Application) {
            return $event->app;
        }

        return $fallback;
    }
}
