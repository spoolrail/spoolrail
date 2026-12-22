<?php

declare(strict_types=1);

use Illuminate\Console\Command;
use Illuminate\Queue\Events\JobProcessed;
use Illuminate\Support\Facades\Event;
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\Message;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionConsumer;
use Spoolrail\Spoolrail\Tests\Concerns\InteractsWithRabbitMq;
use Spoolrail\Spoolrail\Tests\Fixtures\RecordingMessageHandler;
use Spoolrail\Spoolrail\Topology\OwnershipPrefix;

uses(InteractsWithRabbitMq::class);

test('synchronizes every referenced RabbitMQ connection after preflight', function (): void {
    // --- Arrange ---
    $this->addRabbitMqConnection('secondary');
    $prefix = app(OwnershipPrefix::class)->current();

    Spoolrail::subscribe('orders', 'rabbit-orders', RecordingMessageHandler::class)
        ->onConnection('rabbitmq');
    Spoolrail::subscribe('orders', 'secondary-orders', RecordingMessageHandler::class)
        ->onConnection('secondary');
    Spoolrail::subscribe('orders', 'local-orders', RecordingMessageHandler::class);

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:ensure-topology')
        ->expectsOutputToContain('Synchronized topology for connection [rabbitmq].')
        ->expectsOutputToContain('Synchronized topology for connection [secondary].')
        ->expectsOutputToContain('Connection [array] has no package-managed topology and was not changed.')
        ->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
    expect($this->rabbitMqQueueExists("$prefix--rabbit-orders"))->toBeTrue();
    expect($this->rabbitMqQueueExists("$prefix--secondary-orders"))->toBeTrue();
});

test('reports every RabbitMQ preflight failure before applying a valid plan', function (): void {
    // --- Arrange ---
    $this->addRabbitMqConnection('secondary');
    $this->addRabbitMqConnection('tertiary');
    $prefix = app(OwnershipPrefix::class)->current();

    $this->declareRabbitMqExchange('secondary-orders', type: 'direct');
    $this->declareRabbitMqExchange('tertiary-orders', type: 'direct');

    Spoolrail::subscribe('orders', 'rabbit-orders', RecordingMessageHandler::class)
        ->onConnection('rabbitmq');
    Spoolrail::subscribe('secondary-orders', 'secondary-orders', RecordingMessageHandler::class)
        ->onConnection('secondary');
    Spoolrail::subscribe('tertiary-orders', 'tertiary-orders', RecordingMessageHandler::class)
        ->onConnection('tertiary');

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:ensure-topology')
        ->expectsOutputToContain('Spoolrail topology preflight failed.')
        ->expectsOutputToContain('[secondary] RabbitMQ exchange [secondary-orders] is incompatible')
        ->expectsOutputToContain('[tertiary] RabbitMQ exchange [tertiary-orders] is incompatible')
        ->run();

    // --- Assert ---
    expect($exitCode)->toBe(Command::FAILURE);
    expect($this->rabbitMqQueueExists("$prefix--rabbit-orders"))->toBeFalse();
});

test('creates a missing subscription with a management user that is not an administrator', function (): void {
    // --- Arrange ---
    $username = $this->createRabbitMqUser(password: 'secret', tags: ['management']);
    config()->set('spoolrail.connections.rabbitmq.management.username', $username);
    config()->set('spoolrail.connections.rabbitmq.management.password', 'secret');

    $queueName = app(OwnershipPrefix::class)->current().'--warehouse';

    Spoolrail::subscribe('orders', 'warehouse', RecordingMessageHandler::class)
        ->onConnection('rabbitmq');

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:ensure-topology')->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
    expect($this->rabbitMqQueueExists($queueName))->toBeTrue();
});

test('accepts repeated synchronization without replacing an existing quorum queue', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'sync');
    RecordingMessageHandler::reset();
    $this->defaultToQuorumQueues();

    $queueName = app(OwnershipPrefix::class)->current().'--warehouse';

    Spoolrail::subscribe('orders', 'warehouse', RecordingMessageHandler::class)
        ->onConnection('rabbitmq');

    // --- Act ---
    $firstSync = $this->artisan('spoolrail:ensure-topology')->run();
    $published = Spoolrail::connection('rabbitmq')->publish(
        'orders',
        Message::make('order.created', ['reference' => 'A-42']),
    );
    $secondSync = $this->artisan('spoolrail:ensure-topology')->run();

    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, $consumer->stop(...));
    $consumer->consume(['warehouse']);

    // --- Assert ---
    $queue = $this->rabbitMqQueue($queueName);

    expect($firstSync)->toBe(0);
    expect($secondSync)->toBe(0);
    expect($queue)->toMatchArray(['type' => 'quorum']);
    expect(data_get($queue, 'arguments.x-delivery-limit'))->toBe(-1);
    expect(data_get($queue, 'arguments.x-single-active-consumer'))->toBeTrue();
    expect(RecordingMessageHandler::$messages)->toHaveCount(1);
    expect(RecordingMessageHandler::$messages[0]->id)->toBe($published->id);
});

test('creates an ordinary RabbitMQ queue when the connection opts out of single active consumer', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.rabbitmq.single_active_consumer', false);
    $queueName = app(OwnershipPrefix::class)->current().'--warehouse';
    Spoolrail::subscribe('orders', 'warehouse', RecordingMessageHandler::class)
        ->onConnection('rabbitmq');

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:ensure-topology')->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
    expect($this->rabbitMqQueue($queueName)['arguments'])->not->toHaveKey('x-single-active-consumer');
});
