<?php

declare(strict_types=1);

use Illuminate\Contracts\Debug\ExceptionHandler;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\Message;
use Spoolrail\Spoolrail\Subscriptions\ConsumerSupervisor;
use Spoolrail\Spoolrail\Subscriptions\StartConsumerProcess;
use Spoolrail\Spoolrail\Subscriptions\TerminationSignal;
use Spoolrail\Spoolrail\Tests\Fixtures\RecordingMessageHandler;

beforeEach(function (): void {
    RecordingMessageHandler::reset();
});

test('supervises every active subscription on the default connection', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.default', 'events');
    config()->set('spoolrail.connections.events', ['driver' => 'recording']);
    config()->set('spoolrail.connections.partner', ['driver' => 'recording']);

    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class);
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class);
    Spoolrail::subscribe('orders', 'partner-orders', RecordingMessageHandler::class)
        ->onConnection('partner');

    $supervisor = Mockery::mock(ConsumerSupervisor::class);
    $supervisor->expects('supervise')
        ->with(['warehouse-orders', 'billing-orders'], Mockery::type(Closure::class))
        ->andReturnTrue();
    app()->instance(ConsumerSupervisor::class, $supervisor);

    // --- Act ---
    $exitCode = $this->artisan('spoolrail')->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
});

test('supervises subscriptions selected by a named connection', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.events', ['driver' => 'recording']);

    Spoolrail::subscribe('orders', 'default-orders', RecordingMessageHandler::class);
    Spoolrail::subscribe('orders', 'event-orders', RecordingMessageHandler::class)
        ->onConnection('events');

    $supervisor = Mockery::mock(ConsumerSupervisor::class);
    $supervisor->expects('supervise')
        ->with(['event-orders'], Mockery::type(Closure::class))
        ->andReturnTrue();
    app()->instance(ConsumerSupervisor::class, $supervisor);

    // --- Act ---
    $exitCode = $this->artisan('spoolrail --connection=events')->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
});

test('supervises one non-array subscription through the same runtime', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.events', ['driver' => 'recording']);

    Spoolrail::subscribe('orders', 'event-orders', RecordingMessageHandler::class)
        ->onConnection('events');

    $supervisor = Mockery::mock(ConsumerSupervisor::class);
    $supervisor->expects('supervise')
        ->with(['event-orders'], Mockery::type(Closure::class))
        ->andReturnTrue();
    app()->instance(ConsumerSupervisor::class, $supervisor);

    // --- Act ---
    $exitCode = $this->artisan('spoolrail event-orders')->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
});

test('keeps explicit array subscription consumption in process', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'sync');

    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class);
    Spoolrail::publish('orders', Message::make('order.created', ['order_id' => 42]));

    $supervisor = Mockery::mock(ConsumerSupervisor::class);
    $supervisor->shouldNotReceive('supervise');
    app()->instance(ConsumerSupervisor::class, $supervisor);

    // --- Act ---
    $exitCode = $this->artisan('spoolrail warehouse-orders')->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
    expect(RecordingMessageHandler::$messages)->toHaveCount(1);
    expect(RecordingMessageHandler::$messages[0]->payload)->toBe(['order_id' => 42]);
});

test('rejects a connection option when selecting one subscription without reporting', function (): void {
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class);

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldNotReceive('report');
    app()->instance(ExceptionHandler::class, $exceptions);

    $this->artisan('spoolrail warehouse-orders --connection=array')
        ->expectsOutputToContain('The [--connection] option cannot be used when a subscription is selected.')
        ->assertFailed();
});

test('rejects a blank connection option without reporting', function (string $connection): void {
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldNotReceive('report');
    app()->instance(ExceptionHandler::class, $exceptions);

    $this->artisan('spoolrail', ['--connection' => $connection])
        ->expectsOutputToContain('The --connection option must name a Spoolrail connection.')
        ->assertFailed();
})->with([
    'empty' => '',
    'whitespace' => ' ',
]);

test('rejects all-subscription supervision for an array connection without reporting', function (): void {
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class);

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldNotReceive('report');
    app()->instance(ExceptionHandler::class, $exceptions);

    $this->artisan('spoolrail')
        ->expectsOutputToContain('Spoolrail cannot supervise every subscription on the in-process [array] connection. Select one subscription explicitly.')
        ->assertFailed();
});

test('reports and rejects a connection without active subscriptions', function (): void {
    config()->set('spoolrail.connections.events', ['driver' => 'recording']);

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->expects('report')->once()->with(Mockery::type(ConfigurationException::class));
    app()->instance(ExceptionHandler::class, $exceptions);

    $this->artisan('spoolrail --connection=events')
        ->expectsOutputToContain('Spoolrail connection [events] has no active subscriptions.')
        ->assertFailed();
});

test('reports and renders startup configuration errors before process supervision', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.consumer.exception_cooldown', -1);
    config()->set('spoolrail.connections.events', ['driver' => 'recording']);

    Spoolrail::subscribe('orders', 'event-orders', RecordingMessageHandler::class)
        ->onConnection('events');

    $start = Mockery::mock(StartConsumerProcess::class);
    $start->expects('ensureSupported');
    $start->shouldNotReceive('__invoke');
    app()->instance(StartConsumerProcess::class, $start);

    $termination = Mockery::mock(TerminationSignal::class);
    $termination->shouldNotReceive('current');
    app()->instance(TerminationSignal::class, $termination);

    $reported = null;
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->expects('report')
        ->once()
        ->with(Mockery::type(ConfigurationException::class))
        ->andReturnUsing(function (ConfigurationException $exception) use (&$reported): void {
            $reported = $exception;
        });
    app()->instance(ExceptionHandler::class, $exceptions);

    // --- Act / Assert ---
    $this->artisan('spoolrail event-orders')
        ->expectsOutputToContain('Spoolrail consumer setting [exception_cooldown] must be a non-negative integer.')
        ->assertFailed();

    expect($reported)->toBeInstanceOf(ConfigurationException::class);
});

test('preflights lazy driver configuration before process supervision', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.enabled', true);
    config()->set('spoolrail.connections.events', [
        'driver' => 'rabbitmq',
        'scheme' => 'https',
    ]);

    Spoolrail::subscribe('orders', 'event-orders', RecordingMessageHandler::class)
        ->onConnection('events');

    $start = Mockery::mock(StartConsumerProcess::class);
    $start->expects('ensureSupported');
    $start->shouldNotReceive('__invoke');
    app()->instance(StartConsumerProcess::class, $start);

    $termination = Mockery::mock(TerminationSignal::class);
    $termination->shouldNotReceive('current');
    app()->instance(TerminationSignal::class, $termination);

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->expects('report')->once()->with(Mockery::type(ConfigurationException::class));
    app()->instance(ExceptionHandler::class, $exceptions);

    // --- Act / Assert ---
    $this->artisan('spoolrail event-orders')
        ->expectsOutputToContain('setting [scheme] must be [amqp] or [amqps]')
        ->assertFailed();
});

test('preflights missing or invalid ownership prefix before process supervision', function (?string $prefix, string $expectedError): void {
    // --- Arrange ---
    config()->set('spoolrail.prefix', $prefix);
    config()->set('spoolrail.connections.events', ['driver' => 'rabbitmq']);

    Spoolrail::subscribe('orders', 'event-orders', RecordingMessageHandler::class)
        ->onConnection('events');

    $start = Mockery::mock(StartConsumerProcess::class);
    $start->expects('ensureSupported');
    $start->shouldNotReceive('__invoke');
    app()->instance(StartConsumerProcess::class, $start);

    $termination = Mockery::mock(TerminationSignal::class);
    $termination->shouldNotReceive('current');
    app()->instance(TerminationSignal::class, $termination);

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->expects('report')->once()->with(Mockery::type(ConfigurationException::class));
    app()->instance(ExceptionHandler::class, $exceptions);

    // --- Act / Assert ---
    $this->artisan('spoolrail event-orders')
        ->expectsOutputToContain($expectedError)
        ->assertFailed();
})->with([
    'missing' => [
        null,
        'Spoolrail ownership prefix is required for receive-side operations.',
    ],
    'invalid' => [
        'billing--v2',
        'Spoolrail ownership prefix must contain at most 23 ASCII characters',
    ],
]);
