<?php

declare(strict_types=1);

use Spoolrail\Spoolrail\Contracts\CanClose;
use Spoolrail\Spoolrail\Contracts\Driver;
use Spoolrail\Spoolrail\Delivery;
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\SpoolrailManager;

test('rebuilds only the forgotten default connection on its next request', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.secondary', ['driver' => 'array']);

    $defaultConnection = Spoolrail::connection();
    $secondaryConnection = Spoolrail::connection('secondary');

    // --- Act ---
    Spoolrail::forgetConnection();
    $replacementConnection = Spoolrail::connection();
    $remainingConnection = Spoolrail::connection('secondary');

    // --- Assert ---
    expect($replacementConnection)->not->toBe($defaultConnection);
    expect($remainingConnection)->toBe($secondaryConnection);
});

test('forgets a cached connection even when closing its driver throws', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.flaky', ['driver' => 'flaky']);

    $created = 0;
    Spoolrail::extend('flaky', static function () use (&$created): Driver {
        $created++;

        return new class implements CanClose, Driver
        {
            public function publish(string $topic, string $body, array $headers, ?string $orderingKey = null): void {}

            public function receive(string $subscription, Closure $received, Closure $fail): void {}

            public function acknowledge(Delivery $delivery, Closure $acknowledged, Closure $fail): void {}

            public function release(Delivery $delivery, Closure $released, Closure $fail): void {}

            public function close(): void
            {
                throw new RuntimeException('Socket close failed.');
            }
        };
    });

    $firstConnection = Spoolrail::connection('flaky');

    // --- Act ---
    $caught = null;

    try {
        Spoolrail::forgetConnection('flaky');
    } catch (RuntimeException $exception) {
        $caught = $exception;
    }

    $replacementConnection = Spoolrail::connection('flaky');

    // --- Assert ---
    expect($caught)->toBeInstanceOf(RuntimeException::class);
    expect($caught?->getMessage())->toBe('Socket close failed.');
    expect($replacementConnection)->not->toBe($firstConnection);
    expect($created)->toBe(2);
});

test('closes and forgets all open connections when an Octane worker stops', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.flaky', ['driver' => 'flaky']);
    config()->set('spoolrail.connections.healthy', ['driver' => 'healthy']);

    $closed = [];

    Spoolrail::extend('flaky', static function () use (&$closed): Driver {
        return new class($closed) implements CanClose, Driver
        {
            /** @param  list<string>  $closed */
            public function __construct(private array &$closed) {}

            public function publish(string $topic, string $body, array $headers, ?string $orderingKey = null): void {}

            public function receive(string $subscription, Closure $received, Closure $fail): void {}

            public function acknowledge(Delivery $delivery, Closure $acknowledged, Closure $fail): void {}

            public function release(Delivery $delivery, Closure $released, Closure $fail): void {}

            public function close(): void
            {
                $this->closed[] = 'flaky';

                throw new RuntimeException('Socket close failed.');
            }
        };
    });

    Spoolrail::extend('healthy', static function () use (&$closed): Driver {
        return new class($closed) implements CanClose, Driver
        {
            /** @param  list<string>  $closed */
            public function __construct(private array &$closed) {}

            public function publish(string $topic, string $body, array $headers, ?string $orderingKey = null): void {}

            public function receive(string $subscription, Closure $received, Closure $fail): void {}

            public function acknowledge(Delivery $delivery, Closure $acknowledged, Closure $fail): void {}

            public function release(Delivery $delivery, Closure $released, Closure $fail): void {}

            public function close(): void
            {
                $this->closed[] = 'healthy';
            }
        };
    });

    $flakyBefore = Spoolrail::connection('flaky');
    $healthyBefore = Spoolrail::connection('healthy');

    // --- Act ---
    event('Laravel\Octane\Events\WorkerStopping');

    // --- Assert ---
    expect($closed)->toBe(['flaky', 'healthy']);
    expect(Spoolrail::connection('flaky'))->not->toBe($flakyBefore);
    expect(Spoolrail::connection('healthy'))->not->toBe($healthyBefore);
});

test('does not resolve the manager when an Octane worker stops before Spoolrail is used', function (): void {
    expect(app()->resolved(SpoolrailManager::class))->toBeFalse();

    event('Laravel\Octane\Events\WorkerStopping');

    expect(app()->resolved(SpoolrailManager::class))->toBeFalse();
});
