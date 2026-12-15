<?php

declare(strict_types=1);

use Carbon\CarbonImmutable;
use Illuminate\Contracts\Config\Repository;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Log;
use Illuminate\Support\Facades\Schema;
use Spoolrail\Spoolrail\Contracts\Driver;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\OutboxException;
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\Message;
use Spoolrail\Spoolrail\Outbox\OutboxAssignment;
use Spoolrail\Spoolrail\Outbox\OutboxDispatcher;
use Spoolrail\Spoolrail\Outbox\OutboxLeaseStore;
use Spoolrail\Spoolrail\Outbox\PublishOutbox;
use Spoolrail\Spoolrail\Outbox\StartOutboxProcess;
use Spoolrail\Spoolrail\Tests\Concerns\InteractsWithOutbox;
use Symfony\Component\Process\Process;

uses(InteractsWithOutbox::class);

beforeEach(function (): void {
    config()->set('spoolrail.publisher_retries.times', 0);
});

afterEach(function (): void {
    CarbonImmutable::setTestNow();
});

test('keeps serial dispatch in the parent process when concurrency is one', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.concurrency', 1);
    config()->set('spoolrail.connections.events', ['driver' => 'recording']);

    $driver = Mockery::mock(Driver::class);
    $driver->allows('consume');
    $driver->expects('publish')->once();
    Spoolrail::extend('recording', static fn (): Driver => $driver);

    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['order_id' => 42]),
    );

    $startProcess = Mockery::mock(StartOutboxProcess::class);
    $startProcess->shouldNotReceive('ensureSupported', '__invoke');
    app()->instance(StartOutboxProcess::class, $startProcess);

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
    expect(DB::table('outbox_publications')->count())->toBe(0);
});

test('starts one worker for one active lane when concurrency exceeds one', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.concurrency', '4');
    stageOutboxLane('events', 'orders', 2);

    $publisher = Mockery::mock(PublishOutbox::class);
    $publisher->shouldNotReceive('__invoke');
    app()->instance(PublishOutbox::class, $publisher);

    $process = successfulOutboxProcess();
    $startProcess = Mockery::mock(StartOutboxProcess::class);
    $startProcess->expects('ensureSupported');
    $startProcess->expects('__invoke')->once()->andReturn($process);
    app()->instance(StartOutboxProcess::class, $startProcess);

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
});

test('assigns largest lane backlogs to the currently lightest worker', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.concurrency', 3);
    $orders = stageOutboxLane('events', 'orders', 8);
    $invoices = stageOutboxLane('billing', 'invoices', 7);
    $returns = stageOutboxLane('events', 'returns', 6);
    $refunds = stageOutboxLane('billing', 'refunds', 5);
    $shipments = stageOutboxLane('events', 'shipments', 5);

    $assignments = [];
    $startProcess = Mockery::mock(StartOutboxProcess::class);
    $startProcess->expects('ensureSupported');
    $startProcess->expects('__invoke')
        ->times(3)
        ->andReturnUsing(function (OutboxAssignment $assignment) use (&$assignments): Process {
            $assignments[] = $assignment->laneHeadIds;

            return successfulOutboxProcess();
        });
    app()->instance(StartOutboxProcess::class, $startProcess);

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
    expect($assignments)->toBe([
        [$orders],
        [$invoices, $shipments],
        [$returns, $refunds],
    ]);
});

test('waits for healthy workers without replacing a failed worker', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.concurrency', 2);
    stageOutboxLane('events', 'orders', 1);
    stageOutboxLane('events', 'returns', 1);

    $failed = Mockery::mock(Process::class);
    $failed->expects('isRunning')->once()->andReturnFalse();
    $failed->expects('getExitCode')->once()->andReturn(OutboxDispatcher::REPORTED_FAILURE_EXIT_CODE);
    $failed->expects('hasBeenSignaled')->once()->andReturnFalse();

    $healthy = Mockery::mock(Process::class);
    $healthy->expects('isRunning')->once()->andReturnFalse();
    $healthy->expects('getExitCode')->once()->andReturn(0);

    $startProcess = Mockery::mock(StartOutboxProcess::class);
    $startProcess->expects('ensureSupported');
    $startProcess->expects('__invoke')->twice()->andReturn($failed, $healthy);
    app()->instance(StartOutboxProcess::class, $startProcess);

    $handler = Mockery::mock(ExceptionHandler::class);
    $handler->shouldNotReceive('report');
    app()->instance(ExceptionHandler::class, $handler);

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    expect($exitCode)->toBe(1);
});

test('reports unexpected non-zero worker exits but suppresses cooperative shutdown signal exits', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.concurrency', 2);
    stageOutboxLane('events', 'orders', 1);
    stageOutboxLane('events', 'returns', 1);

    $crashed = Mockery::mock(Process::class);
    $crashed->expects('isRunning')->once()->andReturnFalse();
    $crashed->expects('getExitCode')->once()->andReturn(255);
    $crashed->expects('hasBeenSignaled')->once()->andReturnFalse();

    $killed = Mockery::mock(Process::class);
    $killed->expects('isRunning')->once()->andReturnFalse();
    $killed->expects('getExitCode')->once()->andReturn(137);
    $killed->expects('hasBeenSignaled')->once()->andReturnTrue();
    $killed->expects('getTermSignal')->once()->andReturn(SIGKILL);

    $startProcess = Mockery::mock(StartOutboxProcess::class);
    $startProcess->expects('ensureSupported');
    $startProcess->expects('__invoke')->twice()->andReturn($crashed, $killed);

    $reported = [];
    $handler = Mockery::mock(ExceptionHandler::class);
    $handler->expects('report')
        ->twice()
        ->andReturnUsing(function (OutboxException $exception) use (&$reported): void {
            $reported[] = $exception->getMessage();
        });

    $dispatcher = new OutboxDispatcher(
        app('config'),
        app(PublishOutbox::class),
        $startProcess,
        $handler,
        app(OutboxLeaseStore::class),
    );

    // --- Act ---
    $succeeded = $dispatcher(static function (): void {});

    // --- Assert ---
    expect($succeeded)->toBeFalse();
    expect($reported)->toBe([
        'Spoolrail outbox worker process exited with code [255].',
        'Spoolrail outbox worker process was terminated by signal [9].',
    ]);
});

test('reports OutboxException when a real worker subprocess is terminated by an external signal', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.concurrency', 2);
    stageOutboxLane('events', 'orders', 1);

    $process = new Process([
        PHP_BINARY,
        '-r',
        'exec("kill -KILL ".getmypid()); usleep(1000000);',
    ], timeout: 10);

    $startProcess = Mockery::mock(StartOutboxProcess::class);
    $startProcess->expects('ensureSupported');
    $startProcess->expects('__invoke')
        ->once()
        ->andReturnUsing(function () use ($process): Process {
            $process->start();

            return $process;
        });

    $reported = [];
    $handler = Mockery::mock(ExceptionHandler::class);
    $handler->expects('report')
        ->once()
        ->andReturnUsing(function (Throwable $exception) use (&$reported): void {
            $reported[] = $exception;
        });

    $dispatcher = new OutboxDispatcher(
        app('config'),
        app(PublishOutbox::class),
        $startProcess,
        $handler,
        app(OutboxLeaseStore::class),
    );

    // --- Act ---
    $succeeded = $dispatcher(static function (): void {});

    // --- Assert ---
    expect($succeeded)->toBeFalse();
    expect($reported)->toHaveCount(1);
    expect($reported[0])->toBeInstanceOf(OutboxException::class);
    expect($reported[0]->getMessage())->toBe('Spoolrail outbox worker process was terminated by signal [9].');
});

test('does not report worker termination caused by the cooperative stop signal', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.concurrency', 2);
    stageOutboxLane('events', 'orders', 1);

    $dispatcher = null;
    $worker = Mockery::mock(Process::class);
    $worker->expects('isRunning')
        ->twice()
        ->andReturnUsing(function () use (&$dispatcher): bool {
            static $calls = 0;
            $calls++;

            if ($calls === 1) {
                $dispatcher->stop(SIGTERM);

                return true;
            }

            return false;
        });
    $worker->expects('signal')->once()->with(SIGTERM);
    $worker->expects('getExitCode')->once()->andReturn(143);
    $worker->expects('hasBeenSignaled')->once()->andReturnTrue();
    $worker->expects('getTermSignal')->once()->andReturn(SIGTERM);

    $startProcess = Mockery::mock(StartOutboxProcess::class);
    $startProcess->expects('ensureSupported');
    $startProcess->expects('__invoke')->once()->andReturn($worker);

    $handler = Mockery::mock(ExceptionHandler::class);
    $handler->shouldNotReceive('report');

    $dispatcher = new OutboxDispatcher(
        app('config'),
        app(PublishOutbox::class),
        $startProcess,
        $handler,
        app(OutboxLeaseStore::class),
    );

    // --- Act ---
    $succeeded = $dispatcher(static function (): void {});

    // --- Assert ---
    expect($succeeded)->toBeFalse();
});

test('forwards cooperative termination to every worker and waits for them', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.concurrency', 2);
    stageOutboxLane('events', 'orders', 1);
    stageOutboxLane('events', 'returns', 1);

    $dispatcher = null;
    $first = Mockery::mock(Process::class);
    $first->expects('isRunning')
        ->twice()
        ->andReturnUsing(function () use (&$dispatcher): bool {
            static $calls = 0;
            $calls++;

            if ($calls === 1) {
                $dispatcher->stop(SIGTERM);

                return true;
            }

            return false;
        });
    $first->expects('signal')->once()->with(SIGTERM);
    $first->expects('getExitCode')->once()->andReturn(0);

    $second = Mockery::mock(Process::class);
    $second->expects('isRunning')->twice()->andReturn(true, false);
    $second->expects('signal')->once()->with(SIGTERM);
    $second->expects('getExitCode')->once()->andReturn(0);

    $startProcess = Mockery::mock(StartOutboxProcess::class);
    $startProcess->expects('ensureSupported');
    $startProcess->expects('__invoke')->twice()->andReturn($first, $second);

    $dispatcher = new OutboxDispatcher(
        app('config'),
        app(PublishOutbox::class),
        $startProcess,
        app(ExceptionHandler::class),
        app(OutboxLeaseStore::class),
    );

    // --- Act ---
    $succeeded = $dispatcher(static function (): void {});

    // --- Assert ---
    expect($succeeded)->toBeTrue();
});

test('forcefully stops unresponsive workers after the shutdown deadline without reporting a crash', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.concurrency', 2);
    stageOutboxLane('events', 'orders', 1);

    $clock = 100.0;
    $dispatcher = null;

    $worker = Mockery::mock(Process::class);
    $worker->expects('isRunning')
        ->times(3)
        ->andReturnUsing(function () use (&$dispatcher): bool {
            static $calls = 0;
            $calls++;

            if ($calls === 1) {
                $dispatcher->stop(SIGTERM);
            }

            return true;
        });
    $worker->expects('signal')->once()->with(SIGTERM);
    $worker->expects('stop')->once()->with(0, SIGKILL)->andReturn(137);

    $startProcess = Mockery::mock(StartOutboxProcess::class);
    $startProcess->expects('ensureSupported');
    $startProcess->expects('__invoke')->once()->andReturn($worker);

    $handler = Mockery::mock(ExceptionHandler::class);
    $handler->shouldNotReceive('report');

    Log::shouldReceive('warning')
        ->once()
        ->with('Spoolrail forcefully stopped an unresponsive outbox worker process.');

    $dispatcher = outboxDispatcherWithClock($startProcess, $handler, $clock, 5.0);

    // --- Act ---
    $succeeded = $dispatcher(static function (): void {});

    // --- Assert ---
    $leaseRow = DB::table(OutboxLeaseStore::TABLE)->where('name', OutboxLeaseStore::LOCK_NAME)->sole();

    expect($succeeded)->toBeFalse();
    expect($clock)->toBe(110.0);
    expect((int) $leaseRow->expires_at)->toBe(0);
});

test('caps worker shutdown grace period to the remaining lease duration', function (): void {
    // --- Arrange ---
    CarbonImmutable::setTestNow('2026-08-06 12:00:00 UTC');
    config()->set('spoolrail.outbox.concurrency', 2);
    stageOutboxLane('events', 'orders', 1);

    $ttl = app(OutboxLeaseStore::class)->ttlSeconds();
    $clock = 100.0;

    $worker = Mockery::mock(Process::class);
    $worker->expects('isRunning')
        ->times(3)
        ->andReturnUsing(function () use ($ttl): bool {
            static $calls = 0;
            $calls++;

            if ($calls === 1) {
                Schema::drop(OutboxLeaseStore::TABLE);
                CarbonImmutable::setTestNow(
                    CarbonImmutable::parse('2026-08-06 12:00:00 UTC')->addSeconds($ttl - 4),
                );
            }

            return true;
        });
    $worker->expects('signal')->once()->with(SIGTERM);
    $worker->expects('stop')->once()->with(0, SIGKILL)->andReturn(137);

    $startProcess = Mockery::mock(StartOutboxProcess::class);
    $startProcess->expects('ensureSupported');
    $startProcess->expects('__invoke')->once()->andReturn($worker);

    $handler = Mockery::mock(ExceptionHandler::class);
    $handler->shouldNotReceive('report');

    Log::shouldReceive('warning')
        ->once()
        ->with('Spoolrail lost the outbox dispatch lease and is stopping the current run.');
    Log::shouldReceive('warning')
        ->once()
        ->with('Spoolrail forcefully stopped an unresponsive outbox worker process.');

    $dispatcher = outboxDispatcherWithClock($startProcess, $handler, $clock, 2.0);

    // --- Act ---
    $succeeded = $dispatcher(static function (): void {});

    // --- Assert ---
    expect($succeeded)->toBeFalse();
    expect($clock)->toBe(104.0);
});

test('forcefully stops unresponsive workers on the next poll when the lease was already taken over', function (): void {
    // --- Arrange ---
    CarbonImmutable::setTestNow('2026-08-06 12:00:00 UTC');
    config()->set('spoolrail.outbox.concurrency', 2);
    stageOutboxLane('events', 'orders', 1);

    $replacementExpiry = CarbonImmutable::parse('2026-08-06 12:10:00 UTC')->getTimestamp();
    $clock = 100.0;

    $worker = Mockery::mock(Process::class);
    $worker->expects('isRunning')
        ->twice()
        ->andReturnUsing(function () use ($replacementExpiry): bool {
            static $calls = 0;
            $calls++;

            if ($calls === 1) {
                DB::table(OutboxLeaseStore::TABLE)
                    ->where('name', OutboxLeaseStore::LOCK_NAME)
                    ->update([
                        'owner' => 'replacement-dispatcher',
                        'expires_at' => $replacementExpiry,
                    ]);
                CarbonImmutable::setTestNow('2026-08-06 12:00:25 UTC');
            }

            return true;
        });
    $worker->expects('signal')->once()->with(SIGTERM);
    $worker->expects('stop')->once()->with(0, SIGKILL)->andReturn(137);

    $startProcess = Mockery::mock(StartOutboxProcess::class);
    $startProcess->expects('ensureSupported');
    $startProcess->expects('__invoke')->once()->andReturn($worker);

    $handler = Mockery::mock(ExceptionHandler::class);
    $handler->shouldNotReceive('report');

    Log::shouldReceive('warning')
        ->once()
        ->with('Spoolrail lost the outbox dispatch lease and is stopping the current run.');
    Log::shouldReceive('warning')
        ->once()
        ->with('Spoolrail forcefully stopped an unresponsive outbox worker process.');

    $dispatcher = outboxDispatcherWithClock($startProcess, $handler, $clock, 0.01);

    // --- Act ---
    $succeeded = $dispatcher(static function (): void {});

    // --- Assert ---
    $leaseRow = DB::table(OutboxLeaseStore::TABLE)->where('name', OutboxLeaseStore::LOCK_NAME)->sole();

    expect($succeeded)->toBeFalse();
    expect($clock)->toBe(100.01);
    expect($leaseRow->owner)->toBe('replacement-dispatcher');
    expect((int) $leaseRow->expires_at)->toBe($replacementExpiry);
});

test('stops concurrent workers when the dispatch lease is lost mid-run', function (): void {
    // --- Arrange ---
    CarbonImmutable::setTestNow('2026-08-06 12:00:00 UTC');
    config()->set('spoolrail.outbox.concurrency', 2);
    stageOutboxLane('events', 'orders', 1);

    $replacementExpiry = CarbonImmutable::parse('2026-08-06 12:10:00 UTC')->getTimestamp();

    $worker = Mockery::mock(Process::class);
    $worker->expects('isRunning')
        ->twice()
        ->andReturnUsing(function () use ($replacementExpiry): bool {
            static $calls = 0;
            $calls++;

            if ($calls === 1) {
                DB::table(OutboxLeaseStore::TABLE)
                    ->where('name', OutboxLeaseStore::LOCK_NAME)
                    ->update([
                        'owner' => 'replacement-dispatcher',
                        'expires_at' => $replacementExpiry,
                    ]);
                CarbonImmutable::setTestNow('2026-08-06 12:00:25 UTC');

                return true;
            }

            return false;
        });
    $worker->expects('signal')->once()->with(SIGTERM);
    $worker->expects('getExitCode')->once()->andReturn(0);

    $startProcess = Mockery::mock(StartOutboxProcess::class);
    $startProcess->expects('ensureSupported');
    $startProcess->expects('__invoke')->once()->andReturn($worker);

    Log::shouldReceive('warning')
        ->once()
        ->with('Spoolrail lost the outbox dispatch lease and is stopping the current run.');

    $dispatcher = new OutboxDispatcher(
        app('config'),
        app(PublishOutbox::class),
        $startProcess,
        app(ExceptionHandler::class),
        app(OutboxLeaseStore::class),
    );

    // --- Act ---
    $succeeded = $dispatcher(static function (): void {});

    // --- Assert ---
    $leaseRow = DB::table(OutboxLeaseStore::TABLE)->where('name', OutboxLeaseStore::LOCK_NAME)->sole();

    expect($succeeded)->toBeTrue();
    expect($leaseRow->owner)->toBe('replacement-dispatcher');
    expect((int) $leaseRow->expires_at)->toBe($replacementExpiry);
});

test('drains sibling worker pipes concurrently while waiting for earlier workers', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.concurrency', 2);
    stageOutboxLane('events', 'orders', 1);
    stageOutboxLane('events', 'returns', 1);

    $marker = tempnam(sys_get_temp_dir(), 'spoolrail-outbox-pipe-');
    unlink($marker);

    $processes = [
        new Process([
            PHP_BINARY,
            '-r',
            '$deadline = microtime(true) + 5.0; while (! is_file($argv[1])) { if (microtime(true) >= $deadline) { exit(1); } usleep(10000); }',
            $marker,
        ], timeout: 10),
        new Process([
            PHP_BINARY,
            '-r',
            'fwrite(STDERR, str_repeat("x", 262144)); file_put_contents($argv[1], "done");',
            $marker,
        ], timeout: 10),
    ];
    $capturedBytes = 0;

    $startProcess = Mockery::mock(StartOutboxProcess::class);
    $startProcess->expects('ensureSupported');
    $startProcess->expects('__invoke')
        ->twice()
        ->andReturnUsing(function (OutboxAssignment $assignment, Closure $writeOutput) use (&$processes): Process {
            $process = array_shift($processes);
            $process->start(function (string $type, string $output) use ($process, $writeOutput): void {
                $writeOutput($output);

                if ($type === Process::OUT) {
                    $process->clearOutput();
                } else {
                    $process->clearErrorOutput();
                }
            });

            return $process;
        });

    $dispatcher = new OutboxDispatcher(
        app('config'),
        app(PublishOutbox::class),
        $startProcess,
        app(ExceptionHandler::class),
        app(OutboxLeaseStore::class),
    );

    try {
        // --- Act ---
        $succeeded = $dispatcher(function (string $output) use (&$capturedBytes): void {
            $capturedBytes += strlen($output);
        });

        // --- Assert ---
        expect($succeeded)->toBeTrue();
        expect($capturedBytes)->toBe(262_144);
    } finally {
        if (is_file($marker)) {
            unlink($marker);
        }
    }
});

test('rejects invalid concurrency before discovering lanes or starting workers', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.concurrency', '2workers');
    Schema::drop('outbox_publications');

    $startProcess = Mockery::mock(StartOutboxProcess::class);
    $startProcess->shouldNotReceive('ensureSupported', '__invoke');
    app()->instance(StartOutboxProcess::class, $startProcess);

    // --- Act / Assert ---
    expect(fn () => app(OutboxDispatcher::class)(static function (): void {}))
        ->toThrow(
            ConfigurationException::class,
            'Spoolrail outbox concurrency must be a positive integer.',
        );
});

test('rejects invalid exception cooldown before checking for pending rows', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.exception_cooldown', -1);
    Schema::drop('outbox_publications');

    // --- Act / Assert ---
    expect(fn () => app(OutboxDispatcher::class)(static function (): void {}))
        ->toThrow(
            ConfigurationException::class,
            'Spoolrail outbox exception cooldown must be a non-negative integer.',
        );
});

function stageOutboxLane(string $connection, string $topic, int $size): int
{
    config()->set("spoolrail.connections.$connection", ['driver' => 'array']);

    foreach (range(1, $size) as $sequence) {
        Spoolrail::connection($connection)->publish(
            $topic,
            Message::make('test.message', ['sequence' => $sequence]),
        );
    }

    return (int) DB::table('outbox_publications')
        ->where('connection', $connection)
        ->where('topic', $topic)
        ->min('id');
}

function successfulOutboxProcess(): Process
{
    $process = Mockery::mock(Process::class);
    $process->expects('isRunning')->once()->andReturnFalse();
    $process->expects('getExitCode')->once()->andReturn(0);

    return $process;
}

function outboxDispatcherWithClock(
    StartOutboxProcess $startProcess,
    ExceptionHandler $exceptions,
    float &$clock,
    float $pauseStepSeconds,
): OutboxDispatcher {
    return new class(app('config'), app(PublishOutbox::class), $startProcess, $exceptions, app(OutboxLeaseStore::class), $clock, $pauseStepSeconds) extends OutboxDispatcher
    {
        public function __construct(
            Repository $config,
            PublishOutbox $publisher,
            StartOutboxProcess $startProcess,
            ExceptionHandler $exceptions,
            OutboxLeaseStore $lease,
            private float &$clock,
            private float $pauseStepSeconds,
        ) {
            parent::__construct($config, $publisher, $startProcess, $exceptions, $lease);
        }

        protected function now(): float
        {
            return $this->clock;
        }

        protected function pause(): void
        {
            $this->clock += $this->pauseStepSeconds;
        }
    };
}
