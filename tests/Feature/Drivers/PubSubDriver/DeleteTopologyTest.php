<?php

declare(strict_types=1);

use Illuminate\Console\Command;
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\Subscriptions\Subscription;
use Spoolrail\Spoolrail\Tests\Concerns\InteractsWithPubSub;
use Spoolrail\Spoolrail\Tests\Fixtures\RecordingMessageHandler;

uses(InteractsWithPubSub::class);

test('deletes retired-prefix subscriptions without touching a longer active prefix', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.prefix', 'billing-v2');
    Spoolrail::subscribe('orders', 'invoices', RecordingMessageHandler::class)
        ->onConnection('pubsub');
    $this->artisan('spoolrail:ensure-topology')->run();

    $retiredSubscription = new Subscription(
        'orders',
        'invoices',
        RecordingMessageHandler::class,
        static function (): void {},
    );
    Spoolrail::connection('pubsub')->topology()?->planSync(
        [$retiredSubscription],
        'billing',
    )->apply();

    // --- Act ---
    $exitCode = $this->artisan(
        'spoolrail:prune-subscriptions --connection=pubsub --retired-prefix=billing --force',
    )
        ->expectsOutputToContain('Deleted subscription resource [billing--invoices].')
        ->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
    expect($this->pubSubSubscription('invoices', 'billing-v2')->exists())->toBeTrue();
    expect($this->pubSubSubscription('invoices', 'billing')->exists())->toBeFalse();
});

test('refuses to delete a topic while it has subscriptions', function (): void {
    // --- Arrange ---
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('pubsub');
    $this->artisan('spoolrail:ensure-topology')->run();

    // --- Act & Assert ---
    $exitCode = $this->artisan('spoolrail:delete-topic orders --connection=pubsub')
        ->expectsOutputToContain('while it has subscriptions')
        ->run();

    expect($exitCode)->toBe(Command::FAILURE);
    expect($this->pubSubTopic('orders')->exists())->toBeTrue();
    expect($this->pubSubSubscription('warehouse-orders')->exists())->toBeTrue();
});

test('deletes an empty topic explicitly', function (): void {
    // --- Arrange ---
    $this->pubsub->createTopic('orders');

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:delete-topic orders --connection=pubsub')->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
    expect($this->pubSubTopic('orders')->exists())->toBeFalse();
});
