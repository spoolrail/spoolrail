<?php

declare(strict_types=1);

use Illuminate\Cache\ArrayStore;
use Illuminate\Cache\RateLimiter;
use Illuminate\Cache\Repository as CacheRepository;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Spoolrail\Spoolrail\Support\ThrottledReporter;

test('throttles repeated reports per key during the cooldown window', function (): void {
    // --- Arrange ---
    app()->instance(RateLimiter::class, new RateLimiter(new CacheRepository(new ArrayStore)));
    $reported = [];
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldReceive('report')
        ->twice()
        ->andReturnUsing(static function (Throwable $exception) use (&$reported): void {
            $reported[] = $exception;
        });
    $reporter = new ThrottledReporter(app(), $exceptions);

    $first = new RuntimeException('First failure.');
    $duplicate = new RuntimeException('Duplicate failure.');
    $otherKey = new RuntimeException('Different key failure.');

    // --- Act ---
    $firstAllowed = $reporter->reportException('spoolrail:test:key-a', 300, $first);
    $duplicateAllowed = $reporter->reportException('spoolrail:test:key-a', 300, $duplicate);
    $otherAllowed = $reporter->reportException('spoolrail:test:key-b', 300, $otherKey);

    // --- Assert ---
    expect($firstAllowed)->toBeTrue();
    expect($duplicateAllowed)->toBeFalse();
    expect($otherAllowed)->toBeTrue();
    expect($reported)->toBe([$first, $otherKey]);
});

test('disables throttling without resolving the rate limiter when cooldown is zero', function (): void {
    // --- Arrange ---
    $limiterResolved = false;
    app()->bind(RateLimiter::class, static function () use (&$limiterResolved): never {
        $limiterResolved = true;

        throw new RuntimeException('RateLimiter should not be resolved.');
    });
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->expects('report')->twice();
    $reporter = new ThrottledReporter(app(), $exceptions);
    $failure = new RuntimeException('Repeated failure.');

    // --- Act ---
    $first = $reporter->reportException('spoolrail:test:unthrottled', 0, $failure);
    $second = $reporter->reportException('spoolrail:test:unthrottled', 0, $failure);

    // --- Assert ---
    expect($first)->toBeTrue();
    expect($second)->toBeTrue();
    expect($limiterResolved)->toBeFalse();
});

test('fails open when the rate limiter store throws', function (): void {
    // --- Arrange ---
    $limiter = Mockery::mock(RateLimiter::class);
    $limiter->expects('attempt')->once()->andThrow(new RuntimeException('Cache unavailable.'));
    app()->instance(RateLimiter::class, $limiter);
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $failure = new RuntimeException('Broker unavailable.');
    $exceptions->expects('report')->once()->with($failure);
    $reporter = new ThrottledReporter(app(), $exceptions);

    // --- Act ---
    $allowed = $reporter->reportException('spoolrail:test:fail-open', 300, $failure);

    // --- Assert ---
    expect($allowed)->toBeTrue();
});

test('swallows reporter failures without leaking or bypassing cooldown', function (): void {
    // --- Arrange ---
    app()->instance(RateLimiter::class, new RateLimiter(new CacheRepository(new ArrayStore)));
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->expects('report')->once()->andThrow(new RuntimeException('Sentry unreachable.'));
    $reporter = new ThrottledReporter(app(), $exceptions);
    $failure = new RuntimeException('Broker unavailable.');

    // --- Act ---
    $first = $reporter->reportException('spoolrail:test:swallow', 300, $failure);
    $second = $reporter->reportException('spoolrail:test:swallow', 300, $failure);

    // --- Assert ---
    expect($first)->toBeTrue();
    expect($second)->toBeFalse();
});

test('unwraps the exception chain to the innermost root cause class', function (): void {
    $root = new InvalidArgumentException('Bad payload.');
    $wrapped = ConsumerException::subscriptionFailed('orders', new RuntimeException('Middle', previous: $root));

    expect(ThrottledReporter::rootCauseClass($wrapped))->toBe(InvalidArgumentException::class);
    expect(ThrottledReporter::rootCauseClass($root))->toBe(InvalidArgumentException::class);
    expect(ThrottledReporter::rootCauseClass(null))->toBe('none');
});
