<?php

declare(strict_types=1);

use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Support\Facades\Log;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Spoolrail\Spoolrail\Subscriptions\ConsumerConfig;
use Spoolrail\Spoolrail\Subscriptions\ConsumerProcess;
use Spoolrail\Spoolrail\Subscriptions\ConsumerSupervisor;
use Spoolrail\Spoolrail\Subscriptions\StartConsumerProcess;
use Spoolrail\Spoolrail\Subscriptions\TerminationSignal;
use Spoolrail\Spoolrail\Support\ThrottledReporter;
use Symfony\Component\Process\Process;

test('stops without starting children when preflight fails with a reported error', function (): void {
    // --- Arrange ---
    $subscriptions = ['warehouse-orders', 'billing-orders'];
    $start = Mockery::mock(StartConsumerProcess::class);
    $start->expects('ensureSupported');
    $start->expects('preflight')
        ->once()
        ->with($subscriptions, Mockery::type(Closure::class))
        ->andReturn(stoppedConsumerProcess($subscriptions));
    $start->shouldNotReceive('__invoke');
    $config = Mockery::mock(ConsumerConfig::class);
    $config->expects('processes')->once()->andReturn(1);
    $config->expects('idleWaitMilliseconds')->once()->andReturn(100);
    $termination = Mockery::mock(TerminationSignal::class);
    $termination->allows('current')->andReturnNull();
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldNotReceive('report');
    $supervisor = new ConsumerSupervisor(
        $start,
        $termination,
        $config,
        new ThrottledReporter($exceptions),
    );

    // --- Act ---
    $clean = $supervisor->supervise($subscriptions, static function (): void {});

    // --- Assert ---
    expect($clean)->toBeFalse();
});

test('reports an abnormal preflight process exit without starting children', function (): void {
    // --- Arrange ---
    $subscriptions = ['warehouse-orders'];
    $failure = ConsumerException::consumerProcessExitedUnexpectedly(
        $subscriptions,
        'exited with code [1]',
    );
    $start = Mockery::mock(StartConsumerProcess::class);
    $start->expects('ensureSupported');
    $start->expects('preflight')
        ->once()
        ->with($subscriptions, Mockery::type(Closure::class))
        ->andReturn(stoppedConsumerProcess($subscriptions, $failure));
    $start->shouldNotReceive('__invoke');
    $config = Mockery::mock(ConsumerConfig::class);
    $config->allows('processes')->andReturn(1);
    $config->allows('idleWaitMilliseconds')->andReturn(100);
    $termination = Mockery::mock(TerminationSignal::class);
    $termination->allows('current')->andReturnNull();
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->expects('report')->once()->with($failure);
    $supervisor = new ConsumerSupervisor(
        $start,
        $termination,
        $config,
        new ThrottledReporter($exceptions),
    );

    // --- Act ---
    $clean = $supervisor->supervise($subscriptions, static function (): void {});

    // --- Assert ---
    expect($clean)->toBeFalse();
});

test('stops an active preflight process cleanly when signaled before supervision starts', function (): void {
    // --- Arrange ---
    $subscriptions = ['warehouse-orders'];
    $supervisor = null;
    $running = true;
    $preflight = Mockery::mock(ConsumerProcess::class);
    $preflight->allows('isRunning')->andReturnUsing(static function () use (&$running, &$supervisor): bool {
        if ($running && $supervisor instanceof ControlledConsumerSupervisor) {
            $supervisor->stop(SIGINT);
        }

        return $running;
    });
    $preflight->expects('signal')
        ->once()
        ->with(SIGINT)
        ->andReturnUsing(static function () use (&$running): void {
            $running = false;
        });
    $start = Mockery::mock(StartConsumerProcess::class);
    $start->expects('ensureSupported');
    $start->expects('preflight')
        ->once()
        ->with($subscriptions, Mockery::type(Closure::class))
        ->andReturn($preflight);
    $start->shouldNotReceive('__invoke');
    $config = Mockery::mock(ConsumerConfig::class);
    $config->allows('processes')->andReturn(1);
    $config->allows('idleWaitMilliseconds')->andReturn(100);
    $termination = Mockery::mock(TerminationSignal::class);
    $termination->allows('current')->andReturnNull();
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldNotReceive('report');
    $supervisor = controlledConsumerSupervisor(
        $start,
        $termination,
        $config,
        $exceptions,
    );

    // --- Act ---
    $clean = $supervisor->supervise($subscriptions, static function (): void {});

    // --- Assert ---
    expect($clean)->toBeTrue();
});

test('assigns subscriptions evenly to the configured number of static children', function (): void {
    // --- Arrange ---
    $subscriptions = array_map(
        static fn (int $number): string => "orders-$number",
        range(1, 14),
    );
    $startedGroups = [];
    $start = Mockery::mock(StartConsumerProcess::class);
    $start->expects('ensureSupported');
    $start->expects('preflight')
        ->once()
        ->with($subscriptions, Mockery::type(Closure::class))
        ->andReturn(succeededConsumerProcess($subscriptions));
    $start->expects('__invoke')
        ->times(3)
        ->andReturnUsing(function (array $group) use (&$startedGroups): ConsumerProcess {
            $startedGroups[] = $group;

            return runningConsumerProcess($group);
        });
    $config = Mockery::mock(ConsumerConfig::class);
    $config->allows('processes')->andReturn(3);
    $config->allows('idleWaitMilliseconds')->andReturn(100);
    $termination = Mockery::mock(TerminationSignal::class);
    $termination->expects('current')->twice()->andReturn('before', 'after');
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldNotReceive('report');
    $supervisor = controlledConsumerSupervisor(
        $start,
        $termination,
        $config,
        $exceptions,
    );

    // --- Act ---
    $supervisor->supervise($subscriptions, static function (): void {});

    // --- Assert ---
    expect(array_map(count(...), $startedGroups))->toBe([5, 5, 4]);
    expect(array_merge(...$startedGroups))->toBe($subscriptions);
});

test('starts no empty children when process capacity exceeds subscriptions', function (): void {
    // --- Arrange ---
    $subscriptions = ['warehouse-orders', 'billing-orders'];
    $groups = [];
    $start = Mockery::mock(StartConsumerProcess::class);
    $start->expects('ensureSupported');
    $start->expects('preflight')
        ->once()
        ->with($subscriptions, Mockery::type(Closure::class))
        ->andReturn(succeededConsumerProcess($subscriptions));
    $start->expects('__invoke')
        ->twice()
        ->andReturnUsing(function (array $group) use (&$groups): ConsumerProcess {
            $groups[] = $group;

            return runningConsumerProcess($group);
        });
    $config = Mockery::mock(ConsumerConfig::class);
    $config->allows('processes')->andReturn(5);
    $config->allows('idleWaitMilliseconds')->andReturn(100);
    $termination = Mockery::mock(TerminationSignal::class);
    $termination->expects('current')->twice()->andReturn('before', 'after');
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $supervisor = controlledConsumerSupervisor(
        $start,
        $termination,
        $config,
        $exceptions,
    );

    // --- Act ---
    $supervisor->supervise($subscriptions, static function (): void {});

    // --- Assert ---
    expect($groups)->toBe([
        ['warehouse-orders'],
        ['billing-orders'],
    ]);
});

test('restarts a failed group with the same assignment while its sibling stays running', function (): void {
    // --- Arrange ---
    $subscriptions = [
        'warehouse-orders',
        'billing-orders',
        'catalog-orders',
    ];
    $processFailure = ConsumerException::consumerProcessExitedUnexpectedly(
        ['warehouse-orders', 'billing-orders'],
        'exited with code [1]',
    );
    $starts = [];
    $start = Mockery::mock(StartConsumerProcess::class);
    $start->expects('ensureSupported');
    $start->expects('preflight')
        ->once()
        ->with($subscriptions, Mockery::type(Closure::class))
        ->andReturn(succeededConsumerProcess($subscriptions));
    $start->allows('__invoke')->andReturnUsing(
        function (array $group) use (&$starts, $processFailure): ConsumerProcess {
            $label = implode(',', $group);
            $starts[$label] = ($starts[$label] ?? 0) + 1;

            if ($label === 'warehouse-orders,billing-orders' && $starts[$label] === 1) {
                return stoppedConsumerProcess($group, $processFailure);
            }

            return runningConsumerProcess($group);
        },
    );
    $config = Mockery::mock(ConsumerConfig::class);
    $config->allows('processes')->andReturn(2);
    $config->allows('idleWaitMilliseconds')->andReturn(100);
    $termination = Mockery::mock(TerminationSignal::class);
    $termination->expects('current')->times(3)->andReturn('before', 'before', 'after');
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->expects('report')->once()->with($processFailure);
    $supervisor = controlledConsumerSupervisor(
        $start,
        $termination,
        $config,
        $exceptions,
    );

    // --- Act ---
    $supervisor->supervise($subscriptions, static function (): void {});

    // --- Assert ---
    expect($starts)->toBe([
        'warehouse-orders,billing-orders' => 2,
        'catalog-orders' => 1,
    ]);
});

test('kills unresponsive groups after one shared shutdown deadline', function (): void {
    // --- Arrange ---
    $subscriptions = ['warehouse-orders', 'billing-orders'];
    $supervisor = null;
    $signaledAt = [];
    $killedAt = [];
    $start = Mockery::mock(StartConsumerProcess::class);
    $start->expects('ensureSupported');
    $start->expects('preflight')
        ->once()
        ->with($subscriptions, Mockery::type(Closure::class))
        ->andReturn(succeededConsumerProcess($subscriptions));
    $start->expects('__invoke')
        ->twice()
        ->andReturnUsing(function (array $group) use (
            &$supervisor,
            &$signaledAt,
            &$killedAt,
        ): ConsumerProcess {
            $label = implode(',', $group);

            return unresponsiveConsumerProcess(
                $group,
                function () use (&$supervisor, &$signaledAt, $label): void {
                    assert($supervisor instanceof ControlledConsumerSupervisor);
                    $signaledAt[$label] = $supervisor->time();
                },
                function () use (&$supervisor, &$killedAt, $label): void {
                    assert($supervisor instanceof ControlledConsumerSupervisor);
                    $killedAt[$label] = $supervisor->time();
                },
            );
        });
    $config = Mockery::mock(ConsumerConfig::class);
    $config->allows('processes')->andReturn(2);
    $config->allows('idleWaitMilliseconds')->andReturn(100);
    $termination = Mockery::mock(TerminationSignal::class);
    $termination->expects('current')->twice()->andReturn('before', 'after');
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldNotReceive('report');
    Log::shouldReceive('warning')->twice();
    $supervisor = controlledConsumerSupervisor(
        $start,
        $termination,
        $config,
        $exceptions,
    );

    // --- Act ---
    $clean = $supervisor->supervise($subscriptions, static function (): void {});

    // --- Assert ---
    expect($clean)->toBeFalse();
    expect(array_keys($signaledAt))->toBe([
        'warehouse-orders',
        'billing-orders',
    ]);
    expect(array_keys($killedAt))->toBe([
        'warehouse-orders',
        'billing-orders',
    ]);
    expect($signaledAt['warehouse-orders'])->toBe($signaledAt['billing-orders']);
    expect($killedAt['warehouse-orders'])->toBe($killedAt['billing-orders']);
    expect($killedAt['warehouse-orders'] - $signaledAt['warehouse-orders'])->toBe(10.0);
});

test('rejects invalid consumer settings without starting children', function (string $setting): void {
    config()->set("spoolrail.consumer.$setting", 0);
    $start = Mockery::mock(StartConsumerProcess::class);
    $start->allows('ensureSupported');
    $start->shouldNotReceive('preflight');
    $start->shouldNotReceive('__invoke');
    $termination = Mockery::mock(TerminationSignal::class);
    $termination->shouldNotReceive('current');
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $supervisor = new ConsumerSupervisor(
        $start,
        $termination,
        app(ConsumerConfig::class),
        new ThrottledReporter($exceptions),
    );

    expect(fn (): bool => $supervisor->supervise(
        ['warehouse-orders'],
        static function (): void {},
    ))->toThrow(
        ConfigurationException::class,
        "consumer setting [$setting] must be a positive integer",
    );
})->with([
    'process count' => 'processes',
    'idle wait' => 'idle_wait_milliseconds',
]);

test('throttles repeated termination signal read failures during supervision', function (): void {
    // --- Arrange ---
    $start = Mockery::mock(StartConsumerProcess::class);
    $start->expects('ensureSupported');
    $start->expects('preflight')
        ->once()
        ->with(['warehouse-orders'], Mockery::type(Closure::class))
        ->andReturn(succeededConsumerProcess(['warehouse-orders']));
    $start->expects('__invoke')
        ->once()
        ->andReturnUsing(static fn (array $group): ConsumerProcess => runningConsumerProcess($group));

    $config = Mockery::mock(ConsumerConfig::class);
    $config->allows('processes')->andReturn(1);
    $config->allows('idleWaitMilliseconds')->andReturn(100);

    $calls = 0;
    $termination = Mockery::mock(TerminationSignal::class);
    $termination->expects('current')
        ->times(4)
        ->andReturnUsing(static function () use (&$calls): string {
            $calls++;

            if ($calls === 1) {
                return 'before';
            }

            if ($calls < 4) {
                throw new RuntimeException('Cache unavailable.');
            }

            return 'after';
        });

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->expects('report')->once()->with(Mockery::type(ConsumerException::class));

    $supervisor = controlledConsumerSupervisor(
        $start,
        $termination,
        $config,
        $exceptions,
    );

    // --- Act ---
    $clean = $supervisor->supervise(['warehouse-orders'], static function (): void {});

    // --- Assert ---
    expect($clean)->toBeTrue();
});

test('ignores a missing termination signal after booting with an earlier generation', function (): void {
    // --- Arrange ---
    $start = Mockery::mock(StartConsumerProcess::class);
    $start->expects('ensureSupported');
    $start->expects('preflight')
        ->once()
        ->with(['warehouse-orders'], Mockery::type(Closure::class))
        ->andReturn(succeededConsumerProcess(['warehouse-orders']));
    $start->expects('__invoke')
        ->once()
        ->andReturnUsing(static fn (array $group): ConsumerProcess => runningConsumerProcess($group));

    $config = Mockery::mock(ConsumerConfig::class);
    $config->allows('processes')->andReturn(1);
    $config->allows('idleWaitMilliseconds')->andReturn(100);

    $termination = Mockery::mock(TerminationSignal::class);
    $termination->expects('current')
        ->times(3)
        ->andReturn('before', null, 'after');

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldNotReceive('report');

    $supervisor = controlledConsumerSupervisor(
        $start,
        $termination,
        $config,
        $exceptions,
    );

    // --- Act ---
    $clean = $supervisor->supervise(['warehouse-orders'], static function (): void {});

    // --- Assert ---
    expect($clean)->toBeTrue();
    expect($supervisor->time())->toBe(3.0);
});

test('stops when a termination signal arrives during preflight', function (): void {
    // --- Arrange ---
    $subscriptions = ['warehouse-orders'];
    $supervisor = null;
    $generation = 'before';
    $reads = 0;
    $start = Mockery::mock(StartConsumerProcess::class);
    $start->expects('ensureSupported');
    $start->expects('preflight')
        ->once()
        ->with($subscriptions, Mockery::type(Closure::class))
        ->andReturnUsing(static function (array $group) use (&$generation): ConsumerProcess {
            $generation = 'after';

            return succeededConsumerProcess($group);
        });
    $start->expects('__invoke')
        ->once()
        ->with($subscriptions, Mockery::type(Closure::class))
        ->andReturnUsing(static fn (array $group): ConsumerProcess => runningConsumerProcess($group));

    $config = Mockery::mock(ConsumerConfig::class);
    $config->allows('processes')->andReturn(1);
    $config->allows('idleWaitMilliseconds')->andReturn(100);

    $termination = Mockery::mock(TerminationSignal::class);
    $termination->allows('current')
        ->andReturnUsing(static function () use (&$generation, &$reads, &$supervisor): string {
            if (++$reads > 2 && $supervisor instanceof ControlledConsumerSupervisor) {
                $supervisor->stop(SIGTERM);
            }

            return $generation;
        });

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldNotReceive('report');

    $supervisor = controlledConsumerSupervisor(
        $start,
        $termination,
        $config,
        $exceptions,
    );

    // --- Act ---
    $clean = $supervisor->supervise($subscriptions, static function (): void {});

    // --- Assert ---
    expect($clean)->toBeTrue();
    expect($reads)->toBe(2);
});

/** @param  non-empty-list<string>  $subscriptionNames */
function succeededConsumerProcess(array $subscriptionNames): ConsumerProcess
{
    return new class($subscriptionNames, new Process(['true'])) extends ConsumerProcess
    {
        public function isRunning(): bool
        {
            return false;
        }

        public function succeeded(): bool
        {
            return true;
        }
    };
}

/** @param  non-empty-list<string>  $subscriptionNames */
function runningConsumerProcess(array $subscriptionNames): ConsumerProcess
{
    return new class($subscriptionNames, new Process(['true'])) extends ConsumerProcess
    {
        private bool $running = true;

        public function isRunning(): bool
        {
            return $this->running;
        }

        public function signal(int $signal): void
        {
            $this->running = false;
        }

        public function kill(): void
        {
            $this->running = false;
        }
    };
}

/** @param  non-empty-list<string>  $subscriptionNames */
function stoppedConsumerProcess(
    array $subscriptionNames,
    ?ConsumerException $failure = null,
): ConsumerProcess {
    return new class($subscriptionNames, new Process(['true']), $failure) extends ConsumerProcess
    {
        public function __construct(
            array $subscriptionNames,
            Process $process,
            private ?ConsumerException $failure,
        ) {
            parent::__construct($subscriptionNames, $process);
        }

        public function isRunning(): bool
        {
            return false;
        }

        public function succeeded(): bool
        {
            return false;
        }

        public function unreportedFailure(): ?ConsumerException
        {
            return $this->failure;
        }
    };
}

/**
 * @param  non-empty-list<string>  $subscriptionNames
 * @param  Closure(): void  $signal
 * @param  Closure(): void  $kill
 */
function unresponsiveConsumerProcess(
    array $subscriptionNames,
    Closure $signal,
    Closure $kill,
): ConsumerProcess {
    return new class($subscriptionNames, $signal, $kill) extends ConsumerProcess
    {
        public function __construct(
            array $subscriptionNames,
            private Closure $signalProcess,
            private Closure $killProcess,
        ) {
            parent::__construct($subscriptionNames, new Process(['true']));
        }

        public function isRunning(): bool
        {
            return true;
        }

        public function signal(int $signal): void
        {
            ($this->signalProcess)();
        }

        public function kill(): void
        {
            ($this->killProcess)();
        }
    };
}

function controlledConsumerSupervisor(
    StartConsumerProcess $start,
    TerminationSignal $termination,
    ConsumerConfig $config,
    ExceptionHandler $exceptions,
): ControlledConsumerSupervisor {
    return new ControlledConsumerSupervisor(
        $start,
        $termination,
        $config,
        new ThrottledReporter($exceptions),
    );
}

class ControlledConsumerSupervisor extends ConsumerSupervisor
{
    private float $time = 0;

    public function time(): float
    {
        return $this->time;
    }

    #[Override]
    protected function now(): float
    {
        return $this->time;
    }

    #[Override]
    protected function pause(): void
    {
        $this->time++;
    }
}
