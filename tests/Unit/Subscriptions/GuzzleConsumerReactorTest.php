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

test('stops waiting for a pending operation that outlasts the shutdown limit', function (): void {
    // --- Arrange ---
    $completed = false;
    $reactor = new GuzzleConsumerReactor(new CurlMultiHandler(['select_timeout' => 0.001]), 1);
    $reactor->track(new Promise, function () use (&$completed): void {
        $completed = true;
    }, static function (): void {});

    // --- Act ---
    $startedAt = hrtime(true);
    $reactor->awaitPending();
    $elapsedSeconds = (hrtime(true) - $startedAt) / 1_000_000_000;

    // --- Assert ---
    expect($completed)->toBeFalse();
    expect($elapsedSeconds)->toBeGreaterThanOrEqual(2.0)->toBeLessThan(3.0);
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

test('backs off instead of busy-spinning while waiting on a delayed transfer', function (): void {
    // --- Arrange ---
    $handler = new CurlMultiHandler(['select_timeout' => 0.05]);
    $reactor = new GuzzleConsumerReactor($handler, 50);
    $settled = false;
    $promise = $handler(new Request('GET', 'http://127.0.0.1:1'), ['delay' => 80]);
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
    $startedAt = microtime(true);
    $deadline = $startedAt + 2.0;
    $ticks = 0;

    try {
        while ($promise->getState() === PromiseInterface::PENDING && microtime(true) < $deadline) {
            $reactor->wait();
            $ticks++;
        }
    } finally {
        $reactor->cancelPending();
    }

    $elapsedSeconds = microtime(true) - $startedAt;

    // --- Assert ---
    expect($promise->getState())->not->toBe(PromiseInterface::PENDING);
    expect($settled)->toBeTrue();
    expect($ticks)->toBeLessThan(50);
    expect($elapsedSeconds)->toBeLessThan(0.5);
});

test('respects wakeAfterMicroseconds and idleWaitMilliseconds during delayed transfer backoff', function (): void {
    // --- Arrange ---
    $zeroBudgetHandler = new CurlMultiHandler(['select_timeout' => 0.05]);
    $zeroBudgetReactor = new GuzzleConsumerReactor($zeroBudgetHandler, 50);
    $zeroBudgetPromise = $zeroBudgetHandler(new Request('GET', 'http://127.0.0.1:1'), ['delay' => 500]);
    $zeroBudgetReactor->track($zeroBudgetPromise, static function (): void {}, static function (): void {});

    $boundedWakeHandler = new CurlMultiHandler(['select_timeout' => 0.05]);
    $boundedWakeReactor = new GuzzleConsumerReactor($boundedWakeHandler, 50);
    $boundedWakePromise = $boundedWakeHandler(new Request('GET', 'http://127.0.0.1:1'), ['delay' => 500]);
    $boundedWakeReactor->track($boundedWakePromise, static function (): void {}, static function (): void {});

    $boundedIdleHandler = new CurlMultiHandler(['select_timeout' => 0.05]);
    $boundedIdleReactor = new GuzzleConsumerReactor($boundedIdleHandler, 1);
    $boundedIdlePromise = $boundedIdleHandler(new Request('GET', 'http://127.0.0.1:1'), ['delay' => 500]);
    $boundedIdleReactor->track($boundedIdlePromise, static function (): void {}, static function (): void {});

    try {
        // --- Act ---
        $zeroBudgetStartedAt = microtime(true);
        for ($i = 0; $i < 35; $i++) {
            $zeroBudgetReactor->wait(0);
        }
        $zeroBudgetElapsed = microtime(true) - $zeroBudgetStartedAt;

        $boundedWakeStartedAt = microtime(true);
        for ($i = 0; $i < 35; $i++) {
            $boundedWakeReactor->wait(1_000);
        }
        $boundedWakeElapsed = microtime(true) - $boundedWakeStartedAt;

        $boundedIdleStartedAt = microtime(true);
        for ($i = 0; $i < 35; $i++) {
            $boundedIdleReactor->wait();
        }
        $boundedIdleElapsed = microtime(true) - $boundedIdleStartedAt;
    } finally {
        $zeroBudgetReactor->cancelPending();
        $boundedWakeReactor->cancelPending();
        $boundedIdleReactor->cancelPending();
    }

    // --- Assert ---
    expect($zeroBudgetElapsed)->toBeLessThan(0.08);
    expect($boundedWakeElapsed)->toBeGreaterThanOrEqual(0.015);
    expect($boundedWakeElapsed)->toBeLessThan(0.20);
    expect($boundedIdleElapsed)->toBeGreaterThanOrEqual(0.015);
    expect($boundedIdleElapsed)->toBeLessThan(0.20);
});

test('does not back off when completions immediately track replacement operations', function (): void {
    // --- Arrange ---
    $reactor = new GuzzleConsumerReactor(
        new CurlMultiHandler(['select_timeout' => 0.05]),
        50,
    );
    $completions = 0;
    $current = null;

    $trackNext = function () use (&$trackNext, &$current, &$completions, $reactor): void {
        $current = new Promise;
        $reactor->track(
            $current,
            function () use (&$trackNext, &$completions): void {
                $completions++;
                $trackNext();
            },
            static function (): void {},
        );
    };

    $trackNext();

    // --- Act ---
    $startedAt = microtime(true);

    try {
        for ($i = 0; $i < 20; $i++) {
            $current?->resolve('ok');
            $reactor->wait();
        }
    } finally {
        $reactor->cancelPending();
    }

    $elapsedSeconds = microtime(true) - $startedAt;

    // --- Assert ---
    expect($completions)->toBe(20);
    expect($elapsedSeconds)->toBeLessThan(0.05);
});

test('drains cancelled promise tasks during shutdown so captured objects can be freed immediately', function (): void {
    // --- Arrange ---
    Utils::queue()->run();
    $reactor = new GuzzleConsumerReactor(
        new CurlMultiHandler(['select_timeout' => 0.001]),
        100,
    );
    $sentinel = new stdClass;
    $weakSentinel = WeakReference::create($sentinel);
    $promise = new Promise;
    $reactor->track(
        $promise,
        static function () use ($sentinel): void {
            $sentinel->completed = true;
        },
        static function () use ($sentinel): void {
            $sentinel->failed = true;
        },
    );
    unset($sentinel, $promise);

    // --- Act ---
    $reactor->cancelPending();
    gc_collect_cycles();

    // --- Assert ---
    expect(Utils::queue()->isEmpty())->toBeTrue();
    expect($weakSentinel->get())->toBeNull();
});

test('does not drain unrelated queued tasks when cancelling with no pending operations', function (): void {
    // --- Arrange ---
    Utils::queue()->run();
    $reactor = new GuzzleConsumerReactor(
        new CurlMultiHandler(['select_timeout' => 0.001]),
        100,
    );
    $unrelatedRan = false;
    Utils::queue()->add(function () use (&$unrelatedRan): void {
        $unrelatedRan = true;
    });

    // --- Act ---
    try {
        $reactor->cancelPending();

        // --- Assert ---
        expect($unrelatedRan)->toBeFalse();
    } finally {
        Utils::queue()->run();
    }
});

test('suppresses exceptions thrown by queued tasks while draining cancelled operations', function (): void {
    // --- Arrange ---
    Utils::queue()->run();
    $reactor = new GuzzleConsumerReactor(
        new CurlMultiHandler(['select_timeout' => 0.001]),
        100,
    );
    $cancelled = false;
    $promise = new Promise(
        cancelFn: function () use (&$cancelled): void {
            $cancelled = true;
        },
    );
    $reactor->track($promise, static function (): void {}, static function (): void {});
    Utils::queue()->add(static function (): never {
        throw new RuntimeException('Queued task failed.');
    });

    // --- Act ---
    $reactor->cancelPending();

    // --- Assert ---
    expect($cancelled)->toBeTrue();
    expect(Utils::queue()->isEmpty())->toBeTrue();
});
