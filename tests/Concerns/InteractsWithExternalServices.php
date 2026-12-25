<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Tests\Concerns;

use Closure;
use Dotenv\Dotenv;
use RuntimeException;

trait InteractsWithExternalServices
{
    protected string $externalPrefix;

    protected string $externalResourceStem;

    protected string $externalRunId;

    protected string $externalSubscription;

    protected string $externalTopic;

    /** @var list<string> */
    protected array $externalTopics = [];

    /** @var list<string> */
    protected array $externalSubscriptions = [];

    protected function setUpExternalTestEnvironment(): void
    {
        $path = dirname(__DIR__, 2);
        $environment = "$path/.env.external";

        if (! is_file($environment)) {
            throw new RuntimeException(
                'External tests require [.env.external]. Copy [.env.external.example] and configure the requested provider or providers before running them.',
            );
        }

        Dotenv::createUnsafeMutable($path, '.env.external')->load();

        $this->externalRunId = bin2hex(random_bytes(4));
        $this->externalTopics = [];
        $this->externalSubscriptions = [];

        $this->externalPrefix = 'spoolrail-tests';
        $this->externalResourceStem = "$this->externalPrefix--";
        $this->externalTopic = $this->externalTopicName('events');
        $this->externalSubscription = "consumer-$this->externalRunId";
        $this->externalSubscriptions[] = $this->externalSubscription;

        config()->set('spoolrail.prefix', $this->externalPrefix);
    }

    protected function externalTopicName(string $suffix): string
    {
        $topic = "{$this->externalResourceStem}{$this->externalRunId}-$suffix";
        $this->externalTopics[] = $topic;

        return $topic;
    }

    protected function externalSubscriptionName(string $suffix): string
    {
        $subscription = "consumer-{$this->externalRunId}-$suffix";
        $this->externalSubscriptions[] = $subscription;

        return $subscription;
    }

    /**
     * @template TResult
     *
     * @param  Closure(): TResult  $callback
     * @return TResult
     */
    protected function runExternalOperationWithin(int $seconds, Closure $callback): mixed
    {
        $previousAsyncSignals = pcntl_async_signals();
        $previousAlarmHandler = pcntl_signal_get_handler(SIGALRM);
        $timeout = new RuntimeException("External broker operation exceeded [$seconds] seconds.");

        pcntl_async_signals(true);
        pcntl_signal(SIGALRM, static function () use ($timeout): never {
            throw $timeout;
        });
        pcntl_alarm($seconds);

        try {
            return $callback();
        } finally {
            pcntl_alarm(0);
            pcntl_signal(SIGALRM, $previousAlarmHandler);
            pcntl_async_signals($previousAsyncSignals);
        }
    }

    protected function requiredExternalEnvironment(string $name): string
    {
        $value = getenv($name);

        if (! is_string($value) || trim($value) === '') {
            throw new RuntimeException("External tests require [$name] in [.env.external].");
        }

        return $value;
    }
}
