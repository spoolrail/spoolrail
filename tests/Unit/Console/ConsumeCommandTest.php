<?php

declare(strict_types=1);

use Illuminate\Contracts\Debug\ExceptionHandler;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Spoolrail\Spoolrail\Subscriptions\ConsumerProcess;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionConsumer;

test('reports a shared child failure with its original exception', function (): void {
    // --- Arrange ---
    $failure = new RuntimeException('Broker unavailable.');
    $consumer = Mockery::mock(SubscriptionConsumer::class);
    $consumer->expects('consume')
        ->with(['warehouse-orders', 'billing-orders'])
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
        ->with(['warehouse-orders'])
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
    $consumer->expects('consume')->with(['warehouse-orders']);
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
    config()->set('spoolrail.consumer.exception_cooldown', 60);

    $consumer = Mockery::mock(SubscriptionConsumer::class);
    $consumer->expects('consume')
        ->twice()
        ->with(['warehouse-orders'])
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
