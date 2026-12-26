<?php

declare(strict_types=1);

use Illuminate\Cache\RateLimiter;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Contracts\Queue\Factory as QueueFactory;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\Message;
use Spoolrail\Spoolrail\Subscriptions\ConsumerProcess;
use Spoolrail\Spoolrail\Subscriptions\ConsumerSupervisor;
use Spoolrail\Spoolrail\Subscriptions\StartConsumerProcess;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionConsumer;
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
    config()->set('spoolrail.consumer.idle_wait_milliseconds', 0);
    config()->set('spoolrail.connections.events', ['driver' => 'recording']);

    Spoolrail::subscribe('orders', 'event-orders', RecordingMessageHandler::class)
        ->onConnection('events');

    $start = Mockery::mock(StartConsumerProcess::class);
    $start->expects('ensureSupported');
    $start->shouldNotReceive('preflight');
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
        ->expectsOutputToContain('Spoolrail consumer setting [idle_wait_milliseconds] must be a positive integer.')
        ->assertFailed();

    expect($reported)->toBeInstanceOf(ConfigurationException::class);
});

test('runs preflight in a child process without resolving broker, queue, consumer, or limiter services in the parent', function (): void {
    // --- Arrange ---
    $driverCreated = false;
    Spoolrail::extend('recording', static function () use (&$driverCreated): never {
        $driverCreated = true;

        throw new RuntimeException('Parent process must not construct the broker driver.');
    });
    config()->set('spoolrail.connections.events', ['driver' => 'recording']);

    Spoolrail::subscribe('orders', 'event-orders', RecordingMessageHandler::class)
        ->onConnection('events');

    $consumerResolved = false;
    app()->bind(SubscriptionConsumer::class, static function () use (&$consumerResolved): never {
        $consumerResolved = true;

        throw new RuntimeException('Parent process must not resolve SubscriptionConsumer.');
    });

    $limiterResolved = false;
    app()->bind(RateLimiter::class, static function () use (&$limiterResolved): never {
        $limiterResolved = true;

        throw new RuntimeException('Parent process must not resolve RateLimiter.');
    });

    $queues = Mockery::mock(QueueFactory::class);
    $queues->shouldNotReceive('connection');
    app()->instance(QueueFactory::class, $queues);

    $preflight = Mockery::mock(ConsumerProcess::class);
    $preflight->allows('isRunning')->andReturnFalse();
    $preflight->allows('succeeded')->andReturnFalse();
    $preflight->allows('unreportedFailure')->andReturnNull();

    $start = Mockery::mock(StartConsumerProcess::class);
    $start->expects('ensureSupported');
    $start->expects('preflight')
        ->once()
        ->with(['event-orders'], Mockery::type(Closure::class))
        ->andReturnUsing(static function (array $subscriptions, Closure $writeOutput) use ($preflight): ConsumerProcess {
            $writeOutput("Spoolrail ownership prefix is required for receive-side operations.\n");

            return $preflight;
        });
    $start->shouldNotReceive('__invoke');
    app()->instance(StartConsumerProcess::class, $start);

    $termination = Mockery::mock(TerminationSignal::class);
    $termination->allows('current')->andReturnNull();
    app()->instance(TerminationSignal::class, $termination);

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldNotReceive('report');
    app()->instance(ExceptionHandler::class, $exceptions);

    // --- Act / Assert ---
    $this->artisan('spoolrail event-orders')
        ->expectsOutputToContain('Spoolrail ownership prefix is required for receive-side operations.')
        ->doesntExpectOutputToContain('[event-orders]')
        ->assertFailed();

    expect($driverCreated)->toBeFalse();
    expect($consumerResolved)->toBeFalse();
    expect($limiterResolved)->toBeFalse();
});
