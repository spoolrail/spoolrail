<?php

declare(strict_types=1);

use Illuminate\Console\Command;
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\Tests\Concerns\InteractsWithRabbitMq;
use Spoolrail\Spoolrail\Tests\Fixtures\RecordingMessageHandler;
use Spoolrail\Spoolrail\Topology\OwnershipPrefix;

uses(InteractsWithRabbitMq::class);

test('warns when another managed connection is not inspected', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.default', 'rabbitmq');
    $this->addRabbitMqConnection('secondary');
    Spoolrail::subscribe('orders', 'rabbit-orders', RecordingMessageHandler::class)
        ->onConnection('rabbitmq');

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:prune-subscriptions')
        ->expectsOutputToContain('Other potentially managed connections were not inspected: snssqs, pubsub, secondary.')
        ->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
});

test('deletes only undeclared subscriptions from an explicitly selected RabbitMQ connection', function (): void {
    // --- Arrange ---
    $prefix = app(OwnershipPrefix::class)->current();
    $declaredQueueName = "$prefix--rabbit-orders";
    $undeclaredQueueName = "$prefix--old-orders";

    Spoolrail::subscribe('orders', 'old-orders', RecordingMessageHandler::class);
    Spoolrail::subscribe('orders', 'rabbit-orders', RecordingMessageHandler::class)
        ->onConnection('rabbitmq');
    $this->artisan('spoolrail:ensure-topology')->run();
    $this->declareRabbitMqQueue($undeclaredQueueName);

    // --- Act ---
    $exitCode = $this->artisan(
        'spoolrail:prune-subscriptions --connection=rabbitmq',
    )
        ->expectsOutputToContain(
            "Inspecting connection [rabbitmq] with ownership prefix [$prefix].",
        )
        ->expectsConfirmation('Delete the displayed subscription resources?', 'yes')
        ->expectsOutputToContain("Deleted subscription resource [$undeclaredQueueName].")
        ->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
    expect($this->rabbitMqQueueExists($declaredQueueName))->toBeTrue();
    expect($this->rabbitMqQueueExists($undeclaredQueueName))->toBeFalse();
});

test('keeps declared subscriptions belonging to a sibling RabbitMQ connection in the same broker namespace', function (): void {
    // --- Arrange ---
    $prefix = app(OwnershipPrefix::class)->current();
    $primaryQueueName = "$prefix--rabbit-orders";
    $siblingQueueName = "$prefix--secondary-orders";
    $undeclaredQueueName = "$prefix--old-orders";

    $this->addRabbitMqConnection('secondary');
    Spoolrail::subscribe('orders', 'rabbit-orders', RecordingMessageHandler::class)
        ->onConnection('rabbitmq');
    Spoolrail::subscribe('orders', 'secondary-orders', RecordingMessageHandler::class)
        ->onConnection('secondary');
    $this->artisan('spoolrail:ensure-topology')->run();
    $this->declareRabbitMqQueue($undeclaredQueueName);

    // --- Act ---
    $exitCode = $this->artisan(
        'spoolrail:prune-subscriptions --connection=rabbitmq --force',
    )
        ->expectsOutputToContain("Deleted subscription resource [$undeclaredQueueName].")
        ->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
    expect($this->rabbitMqQueueExists($primaryQueueName))->toBeTrue();
    expect($this->rabbitMqQueueExists($siblingQueueName))->toBeTrue();
    expect($this->rabbitMqQueueExists($undeclaredQueueName))->toBeFalse();
});

test('deletes every RabbitMQ subscription under an explicit retired prefix without touching a longer active prefix', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.prefix', 'billing-v2');
    $retiredQueueName = 'billing--invoices';
    $activeQueueName = 'billing-v2--invoices';

    Spoolrail::subscribe('orders', 'invoices', RecordingMessageHandler::class)
        ->onConnection('rabbitmq');
    $this->artisan('spoolrail:ensure-topology')->run();
    $this->declareRabbitMqQueue($retiredQueueName);

    // --- Act ---
    $exitCode = $this->artisan(
        'spoolrail:prune-subscriptions --connection=rabbitmq --retired-prefix=billing --force',
    )
        ->expectsOutputToContain("Deleted subscription resource [$retiredQueueName].")
        ->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
    expect($this->rabbitMqQueueExists($retiredQueueName))->toBeFalse();
    expect($this->rabbitMqQueueExists($activeQueueName))->toBeTrue();
});

test('refuses to delete the current ownership prefix as retired', function (): void {
    $prefix = app(OwnershipPrefix::class)->current();

    $exitCode = $this->artisan(
        "spoolrail:prune-subscriptions --connection=rabbitmq --retired-prefix=$prefix",
    )
        ->expectsOutputToContain("Ownership prefix [$prefix] is current and cannot be supplied as a retired prefix.")
        ->run();

    expect($exitCode)->toBe(Command::FAILURE);
});
