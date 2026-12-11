<?php

declare(strict_types=1);

use GuzzleHttp\Handler\CurlMultiHandler;
use GuzzleHttp\Promise\Promise;
use GuzzleHttp\Promise\PromiseInterface;
use GuzzleHttp\Promise\RejectedPromise;
use GuzzleHttp\Promise\Utils;
use GuzzleHttp\Psr7\Request;
use Spoolrail\Spoolrail\Subscriptions\GuzzleConsumerReactor;

test('cancels every pending consumer operation during shutdown without invoking stale callbacks', function (): void {
    // --- Arrange ---
    $cancelled = [];
    $completed = [];
    $failures = [];
    $reactor = new GuzzleConsumerReactor(
        new CurlMultiHandler(['select_timeout' => 0.001]),
        100,
    );

    foreach (['receive', 'settlement'] as $operation) {
        $promise = new Promise(
            cancelFn: function () use (&$cancelled, $operation): void {
                $cancelled[] = $operation;
            },
        );
        $reactor->track(
            $promise,
            function () use (&$completed, $operation): void {
                $completed[] = $operation;
            },
            function (Throwable $exception) use (&$failures): void {
                $failures[] = $exception;
            },
        );
    }

    // --- Act ---
    $reactor->cancelPending();
    Utils::queue()->run();

    // --- Assert ---
    expect($cancelled)->toBe(['receive', 'settlement']);
    expect($completed)->toBe([]);
    expect($failures)->toBe([]);
});

test('suppresses queued completion callbacks after pending operations are cancelled', function (): void {
    // --- Arrange ---
    $completed = false;
    $failed = false;
    $reactor = new GuzzleConsumerReactor(
        new CurlMultiHandler(['select_timeout' => 0.001]),
        100,
    );
    $promise = new Promise;
    $reactor->track(
        $promise,
        function () use (&$completed): void {
            $completed = true;
        },
        function () use (&$failed): void {
            $failed = true;
        },
    );
    $promise->resolve('late-result');

    // --- Act ---
    $reactor->cancelPending();
    Utils::queue()->run();

    // --- Assert ---
    expect($completed)->toBeFalse();
    expect($failed)->toBeFalse();
});

test('turns a non-exception promise rejection into a throwable failure', function (): void {
    // --- Arrange ---
    $failure = null;
    $reactor = new GuzzleConsumerReactor(
        new CurlMultiHandler(['select_timeout' => 0.001]),
        100,
    );

    $reactor->track(
        new RejectedPromise('invalid rejection'),
        static function (): void {},
        function (Throwable $exception) use (&$failure): void {
            $failure = $exception;
        },
    );

    // --- Act ---
    $reactor->wait();

    // --- Assert ---
    expect($failure)->toBeInstanceOf(UnexpectedValueException::class);
    expect($failure->getMessage())->toBe('The consumer operation failed without an exception.');
});

test('drains promise callbacks settled during a handler tick on the same wait call', function (): void {
    // --- Arrange ---
    $handler = new CurlMultiHandler(['select_timeout' => 0.05]);
    $reactor = new GuzzleConsumerReactor($handler, 50);
    $settled = false;
    $promise = $handler(new Request('GET', 'http://127.0.0.1:1'), []);
    $reactor->track(
        $promise,
        function () use (&$settled): void {
            $settled = true;
        },
        function () use (&$settled): void {
            $settled = true;
        },
    );

    // --- Act ---
    for ($ticks = 0; $ticks < 20 && $promise->getState() === PromiseInterface::PENDING; $ticks++) {
        $reactor->wait();
    }

    // --- Assert ---
    expect($promise->getState())->not->toBe(PromiseInterface::PENDING);
    expect($settled)->toBeTrue();
});

test('continues cancelling remaining operations when one cancel callback throws', function (): void {
    // --- Arrange ---
    $cancelled = [];
    $reactor = new GuzzleConsumerReactor(
        new CurlMultiHandler(['select_timeout' => 0.001]),
        100,
    );

    $first = new Promise(
        cancelFn: static function (): never {
            throw new RuntimeException('Cancel failed.');
        },
    );
    $second = new Promise(
        cancelFn: function () use (&$cancelled): void {
            $cancelled[] = 'second';
        },
    );

    $reactor->track($first, static function (): void {}, static function (): void {});
    $reactor->track($second, static function (): void {}, static function (): void {});

    // --- Act ---
    $reactor->cancelPending();

    // --- Assert ---
    expect($cancelled)->toBe(['second']);
});
