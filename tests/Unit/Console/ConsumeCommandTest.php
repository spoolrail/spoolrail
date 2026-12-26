<?php

declare(strict_types=1);

use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Foundation\Exceptions\Handler as LaravelExceptionHandler;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\Subscriptions\ConsumerProcess;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionConsumer;
use Spoolrail\Spoolrail\Tests\Fixtures\RecordingMessageHandler;

test('reports a shared child failure with its original exception', function (): void {
    // --- Arrange ---
    $failure = new RuntimeException('Broker unavailable.');
    $consumer = Mockery::mock(SubscriptionConsumer::class);
    $consumer->expects('consume')
        ->with(['warehouse-orders', 'billing-orders'], false, Mockery::type(Closure::class))
        ->andThrow($failure);
    app()->instance(SubscriptionConsumer::class, $consumer);

    $reported = null;
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->expects('report')
        ->with(Mockery::type(ConsumerException::class))
        ->andReturnUsing(function (ConsumerException $exception) use (&$reported): void {
            $reported = $exception;
        });
    app()->instance(ExceptionHandler::class, $exceptions);

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:consume', [
        'subscriptions' => ['warehouse-orders', 'billing-orders'],
    ])->run();

    // --- Assert ---
    expect($exitCode)->toBe(ConsumerProcess::REPORTED_FAILURE_EXIT_CODE);
    expect($reported?->getPrevious())->toBe($failure);
    expect($reported?->getMessage())->toContain('warehouse-orders, billing-orders');
});

test('unwraps ConsumerException wrappers when reporting a child failure', function (): void {
    // --- Arrange ---
    $cause = new RuntimeException('Broker unavailable.');
    $consumer = Mockery::mock(SubscriptionConsumer::class);
    $consumer->expects('consume')
        ->with(['warehouse-orders'], false, Mockery::type(Closure::class))
        ->andThrow(ConsumerException::consumerStopped($cause));
    app()->instance(SubscriptionConsumer::class, $consumer);

    $reported = null;
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->expects('report')
        ->with(Mockery::type(ConsumerException::class))
        ->andReturnUsing(function (ConsumerException $exception) use (&$reported): void {
            $reported = $exception;
        });
    app()->instance(ExceptionHandler::class, $exceptions);

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:consume', [
        'subscriptions' => ['warehouse-orders'],
    ])->run();

    // --- Assert ---
    expect($exitCode)->toBe(ConsumerProcess::REPORTED_FAILURE_EXIT_CODE);
    expect($reported?->getPrevious())->toBe($cause);
});

test('returns successfully after graceful grouped runtime shutdown', function (): void {
    $consumer = Mockery::mock(SubscriptionConsumer::class);
    $consumer->expects('consume')
        ->with(['warehouse-orders'], false, Mockery::type(Closure::class));
    app()->instance(SubscriptionConsumer::class, $consumer);

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldNotReceive('report');
    app()->instance(ExceptionHandler::class, $exceptions);

    $this->artisan('spoolrail:consume', [
        'subscriptions' => ['warehouse-orders'],
    ])->assertSuccessful();
});

test('throttles repeated child process failures with the same root cause across restarts', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.exception_cooldown', 60);

    $consumer = Mockery::mock(SubscriptionConsumer::class);
    $consumer->expects('consume')
        ->twice()
        ->with(['warehouse-orders'], false, Mockery::type(Closure::class))
        ->andThrow(new RuntimeException('Broker unavailable.'));
    app()->instance(SubscriptionConsumer::class, $consumer);

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->expects('report')->once()->with(Mockery::type(ConsumerException::class));
    app()->instance(ExceptionHandler::class, $exceptions);

    // --- Act ---
    $firstExit = $this->artisan('spoolrail:consume', [
        'subscriptions' => ['warehouse-orders'],
    ])->run();
    $secondExit = $this->artisan('spoolrail:consume', [
        'subscriptions' => ['warehouse-orders'],
    ])->run();

    // --- Assert ---
    expect($firstExit)->toBe(ConsumerProcess::REPORTED_FAILURE_EXIT_CODE);
    expect($secondExit)->toBe(ConsumerProcess::REPORTED_FAILURE_EXIT_CODE);
});

test('validates subscriptions in check mode without starting consumption', function (): void {
    // --- Arrange ---
    $consumer = Mockery::mock(SubscriptionConsumer::class);
    $consumer->expects('ensureCanConsume')
        ->once()
        ->with(['warehouse-orders', 'billing-orders']);
    $consumer->shouldNotReceive('consume');
    app()->instance(SubscriptionConsumer::class, $consumer);

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldNotReceive('report');
    app()->instance(ExceptionHandler::class, $exceptions);

    // --- Act / Assert ---
    $this->artisan('spoolrail:consume', [
        'subscriptions' => ['warehouse-orders', 'billing-orders'],
        '--check' => true,
    ])->assertSuccessful();
});

test('reports and renders lazy driver configuration errors in check mode', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.enabled', true);
    config()->set('spoolrail.connections.events', [
        'driver' => 'rabbitmq',
        'scheme' => 'https',
    ]);

    Spoolrail::subscribe('orders', 'event-orders', RecordingMessageHandler::class)
        ->onConnection('events');

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->expects('report')->once()->with(Mockery::type(ConfigurationException::class));
    app()->instance(ExceptionHandler::class, $exceptions);

    // --- Act / Assert ---
    $this->artisan('spoolrail:consume', [
        'subscriptions' => ['event-orders'],
        '--check' => true,
    ])
        ->expectsOutputToContain('setting [scheme] must be [amqp] or [amqps]')
        ->assertExitCode(ConsumerProcess::REPORTED_FAILURE_EXIT_CODE);
});

test('reports and renders non-spoolrail preflight errors in check mode', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.events', ['driver' => 'rabbitmq']);

    Spoolrail::subscribe('orders', 'event-orders', RecordingMessageHandler::class)
        ->onConnection('events')
        ->onQueueConnection('missing-queue');

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->expects('report')->once()->with(Mockery::type(InvalidArgumentException::class));
    app()->instance(ExceptionHandler::class, $exceptions);

    // --- Act / Assert ---
    $this->artisan('spoolrail:consume', [
        'subscriptions' => ['event-orders'],
        '--check' => true,
    ])
        ->expectsOutputToContain('The [missing-queue] queue connection has not been configured.')
        ->assertExitCode(ConsumerProcess::REPORTED_FAILURE_EXIT_CODE);
});

test('reports and renders verbose preflight errors with the reported failure exit code', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.events', ['driver' => 'rabbitmq']);

    Spoolrail::subscribe('orders', 'event-orders', RecordingMessageHandler::class)
        ->onConnection('events')
        ->onQueueConnection('missing-queue');

    $reported = [];
    $handler = new class(app(), $reported) extends LaravelExceptionHandler
    {
        /** @param  list<Throwable>  $reported */
        public function __construct($container, private array &$reported)
        {
            parent::__construct($container);
        }

        public function report(Throwable $e): void
        {
            $this->reported[] = $e;
        }
    };
    app()->instance(ExceptionHandler::class, $handler);

    // --- Act / Assert ---
    $this->artisan('spoolrail:consume', [
        'subscriptions' => ['event-orders'],
        '--check' => true,
        '-v' => true,
    ])
        ->expectsOutputToContain('The [missing-queue] queue connection has not been configured.')
        ->expectsOutputToContain('Exception trace:')
        ->assertExitCode(ConsumerProcess::REPORTED_FAILURE_EXIT_CODE);

    expect($reported)->toHaveCount(1);
    expect($reported[0])->toBeInstanceOf(InvalidArgumentException::class);
});
