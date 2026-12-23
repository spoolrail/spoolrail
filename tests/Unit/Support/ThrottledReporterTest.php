<?php

declare(strict_types=1);

use Illuminate\Cache\RateLimiter;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Support\Facades\Exceptions;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Spoolrail\Spoolrail\Support\ThrottledReporter;

test('reports the same failure once per subject during the cooldown', function (): void {
    // --- Arrange ---
    $exceptions = Exceptions::fake();
    $reporter = app(ThrottledReporter::class);
    $failure = static fn (string $message): RuntimeException => new RuntimeException($message);
    $first = $failure('First failure.');
    $repeated = $failure('Repeated failure.');
    $other = $failure('Other subject failure.');

    // --- Act ---
    $reporter->report($first, per: 'warehouse-orders');
    $reporter->report($repeated, per: 'warehouse-orders');
    $reporter->report($other, per: 'billing-orders');

    // --- Assert ---
    expect($exceptions->reported())->toBe([$first, $other]);
});

test('reports each root cause of a subject once', function (): void {
    // --- Arrange ---
    $exceptions = Exceptions::fake();
    $reporter = app(ThrottledReporter::class);
    $rootCause = new InvalidArgumentException('Bad payload.');
    $first = ConsumerException::subscriptionFailed('orders', $rootCause);
    $repeated = ConsumerException::subscriptionFailed('orders', new RuntimeException('Middle.', previous: $rootCause));
    $other = ConsumerException::subscriptionFailed('orders', new InvalidArgumentException('Bad payload.'));

    // --- Act ---
    $reporter->report($first, per: 'orders');
    $reporter->report($repeated, per: 'orders');
    $reporter->report($other, per: 'orders');

    // --- Assert ---
    expect($exceptions->reported())->toBe([$first, $other]);
});

test('reports every failure without using the cache when the cooldown is zero', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.exception_cooldown', 0);
    $limiter = Mockery::mock(RateLimiter::class);
    $limiter->shouldNotReceive('attempt');
    app()->instance(RateLimiter::class, $limiter);
    $exceptions = Exceptions::fake();
    $reporter = app(ThrottledReporter::class);
    $failure = new RuntimeException('Repeated failure.');

    // --- Act ---
    $reporter->report($failure, per: 'orders');
    $reporter->report($failure, per: 'orders');

    // --- Assert ---
    expect($exceptions->reported())->toBe([$failure, $failure]);
});

test('reports a failure when the cache is unavailable', function (): void {
    // --- Arrange ---
    $limiter = Mockery::mock(RateLimiter::class);
    $limiter->expects('attempt')->andThrow(new RuntimeException('Cache unavailable.'));
    app()->instance(RateLimiter::class, $limiter);
    $exceptions = Exceptions::fake();
    $failure = new RuntimeException('Broker unavailable.');

    // --- Act ---
    app(ThrottledReporter::class)->report($failure, per: 'orders');

    // --- Assert ---
    expect($exceptions->reported())->toBe([$failure]);
});

test('contains a failing exception handler without bypassing the cooldown', function (): void {
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->expects('report')->once()->andThrow(new RuntimeException('Sentry unreachable.'));
    $reporter = new ThrottledReporter($exceptions);
    $failure = new RuntimeException('Broker unavailable.');

    $reporter->report($failure, per: 'orders');
    $reporter->report($failure, per: 'orders');
});
