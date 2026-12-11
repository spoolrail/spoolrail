<?php

declare(strict_types=1);

use Spoolrail\Spoolrail\Contracts\CanClose;
use Spoolrail\Spoolrail\Contracts\Driver;
use Spoolrail\Spoolrail\Delivery;
use Spoolrail\Spoolrail\Facades\Spoolrail;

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
