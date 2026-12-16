<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Console;

use Illuminate\Console\Command;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Spoolrail\Spoolrail\Console\Concerns\RendersSpoolrailErrors;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\SpoolrailException;
use Spoolrail\Spoolrail\SpoolrailManager;
use Spoolrail\Spoolrail\Subscriptions\ConsumerSupervisor;
use Spoolrail\Spoolrail\Subscriptions\Subscription;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionConsumer;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionRegistry;

class SpoolrailCommand extends Command
{
    use RendersSpoolrailErrors;

    protected $signature = 'spoolrail
                            {subscription? : Declared subscription to consume}
                            {--connection= : Spoolrail connection to consume}';

    protected $description = 'Consume Spoolrail subscriptions';

    public function handle(
        SpoolrailManager $manager,
        SubscriptionRegistry $subscriptions,
        SubscriptionConsumer $consumer,
        ConsumerSupervisor $supervisor,
        ExceptionHandler $exceptions,
    ): int {
        $connectionOption = $this->connectionOption();

        if ($connectionOption !== null && trim($connectionOption) === '') {
            $this->components->error('The --connection option must name a Spoolrail connection.');

            return self::FAILURE;
        }

        try {
            $subscriptionName = $this->subscriptionArgument();

            if ($subscriptionName !== null) {
                return $this->consumeSubscription(
                    $subscriptionName,
                    $connectionOption,
                    $manager,
                    $subscriptions,
                    $consumer,
                    $supervisor,
                );
            }

            return $this->consumeConnection($connectionOption, $manager, $subscriptions, $supervisor);
        } catch (SpoolrailException $exception) {
            $this->reportAndRenderSpoolrailError($exceptions, $exception);

            return self::FAILURE;
        }
    }

    private function consumeSubscription(
        string $subscriptionName,
        ?string $connectionOption,
        SpoolrailManager $manager,
        SubscriptionRegistry $subscriptions,
        SubscriptionConsumer $consumer,
        ConsumerSupervisor $supervisor,
    ): int {
        if ($connectionOption !== null) {
            $this->components->error('The [--connection] option cannot be used when a subscription is selected.');

            return self::FAILURE;
        }

        $subscription = $subscriptions->findOrFail($subscriptionName);
        $connectionName = $subscription->connectionName($manager->defaultConnectionName());

        if ($manager->driverName($connectionName) === 'array') {
            $consumer->consume([$subscriptionName], stopWhenIdle: true);

            return self::SUCCESS;
        }

        return $this->supervise($supervisor, [$subscriptionName]);
    }

    private function consumeConnection(
        ?string $connectionOption,
        SpoolrailManager $manager,
        SubscriptionRegistry $subscriptions,
        ConsumerSupervisor $supervisor,
    ): int {
        $defaultConnectionName = $manager->defaultConnectionName();
        $connectionName = $connectionOption ?? $defaultConnectionName;

        if ($manager->driverName($connectionName) === 'array') {
            $this->components->error(
                'Spoolrail cannot supervise every subscription on the in-process [array] connection. Select one subscription explicitly.',
            );

            return self::FAILURE;
        }

        $subscriptionNames = array_values(array_map(
            static fn (Subscription $subscription): string => $subscription->name(),
            array_filter(
                $subscriptions->all(),
                static fn (Subscription $subscription): bool => $subscription->connectionName(
                    $defaultConnectionName,
                ) === $connectionName,
            ),
        ));

        if ($subscriptionNames === []) {
            throw ConfigurationException::noActiveSubscriptions($connectionName);
        }

        return $this->supervise($supervisor, $subscriptionNames);
    }

    /**
     * @param  non-empty-list<string>  $subscriptionNames
     */
    private function supervise(ConsumerSupervisor $supervisor, array $subscriptionNames): int
    {
        $this->trap(
            fn (): array => [SIGINT, SIGTERM, SIGQUIT],
            fn (int $signal) => $supervisor->stop($signal),
        );

        $writeOutput = function (string $label, string $output): void {
            $this->output->write("[$label] $output");
        };

        return $supervisor->supervise($subscriptionNames, $writeOutput)
            ? self::SUCCESS
            : self::FAILURE;
    }

    private function subscriptionArgument(): ?string
    {
        $value = $this->argument('subscription');

        return is_string($value) ? $value : null;
    }

    private function connectionOption(): ?string
    {
        $value = $this->option('connection');

        return is_string($value) ? $value : null;
    }
}
