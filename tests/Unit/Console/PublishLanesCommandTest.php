<?php

declare(strict_types=1);

use Illuminate\Console\OutputStyle;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Spoolrail\Spoolrail\Console\PublishLanesCommand;
use Spoolrail\Spoolrail\Outbox\OutboxAssignment;
use Spoolrail\Spoolrail\Outbox\OutboxDispatcher;
use Spoolrail\Spoolrail\Outbox\PublishOutbox;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Output\BufferedOutput;
use Symfony\Component\Console\Output\ConsoleOutput;

test('publishes assigned lanes through the shared engine', function (): void {
    // --- Arrange ---
    $assignment = new OutboxAssignment(12, [4]);

    $publisher = Mockery::mock(PublishOutbox::class);
    $publisher->shouldNotReceive('stop');
    $publisher->expects('__invoke')->once()->with($assignment)->andReturnTrue();

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldNotReceive('report');

    $command = Mockery::mock(PublishLanesCommand::class)
        ->makePartial()
        ->shouldAllowMockingProtectedMethods();
    $command->expects('readAssignment')->once()->andReturn($assignment);
    $command->allows('trap');

    // --- Act ---
    $exitCode = $command->handle($publisher, $exceptions);

    // --- Assert ---
    expect($exitCode)->toBe(PublishLanesCommand::SUCCESS);
});

test('returns the reported failure exit code when row publication fails', function (): void {
    // --- Arrange ---
    $assignment = new OutboxAssignment(12, [4]);

    $publisher = Mockery::mock(PublishOutbox::class);
    $publisher->expects('__invoke')->once()->with($assignment)->andReturnFalse();

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldNotReceive('report');

    $command = Mockery::mock(PublishLanesCommand::class)
        ->makePartial()
        ->shouldAllowMockingProtectedMethods();
    $command->expects('readAssignment')->once()->andReturn($assignment);
    $command->allows('trap');

    // --- Act ---
    $exitCode = $command->handle($publisher, $exceptions);

    // --- Assert ---
    expect($exitCode)->toBe(OutboxDispatcher::REPORTED_FAILURE_EXIT_CODE);
});

test('writes uncaught worker exceptions to stderr, reports them, and returns the reported failure exit code', function (): void {
    // --- Arrange ---
    $failure = new UnexpectedValueException('Invalid Spoolrail outbox worker assignment.');
    $errorOutput = new BufferedOutput;
    $consoleOutput = new ConsoleOutput;
    $consoleOutput->setErrorOutput($errorOutput);

    $publisher = Mockery::mock(PublishOutbox::class);
    $publisher->shouldNotReceive('__invoke');

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->expects('report')->once()->with($failure);

    $command = Mockery::mock(PublishLanesCommand::class)
        ->makePartial()
        ->shouldAllowMockingProtectedMethods();
    $command->setOutput(new OutputStyle(new ArrayInput([]), $consoleOutput));
    $command->allows('trap');
    $command->expects('readAssignment')->once()->andThrow($failure);

    // --- Act ---
    $exitCode = $command->handle($publisher, $exceptions);

    // --- Assert ---
    expect($exitCode)->toBe(OutboxDispatcher::REPORTED_FAILURE_EXIT_CODE);
    expect($errorOutput->fetch())->toBe("Invalid Spoolrail outbox worker assignment.\n");
});

test('returns failure when reporting an uncaught worker exception throws', function (): void {
    // --- Arrange ---
    $failure = new UnexpectedValueException('Invalid Spoolrail outbox worker assignment.');
    $errorOutput = new BufferedOutput;
    $consoleOutput = new ConsoleOutput;
    $consoleOutput->setErrorOutput($errorOutput);

    $publisher = Mockery::mock(PublishOutbox::class);
    $publisher->shouldNotReceive('__invoke');

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->expects('report')->once()->with($failure)->andThrow(new RuntimeException('Reporting failed.'));

    $command = Mockery::mock(PublishLanesCommand::class)
        ->makePartial()
        ->shouldAllowMockingProtectedMethods();
    $command->setOutput(new OutputStyle(new ArrayInput([]), $consoleOutput));
    $command->allows('trap');
    $command->expects('readAssignment')->once()->andThrow($failure);

    // --- Act ---
    $exitCode = $command->handle($publisher, $exceptions);

    // --- Assert ---
    expect($exitCode)->toBe(PublishLanesCommand::FAILURE);
    expect($errorOutput->fetch())->toBe("Invalid Spoolrail outbox worker assignment.\n");
});

test('requests a cooperative stop for termination signals', function (): void {
    // --- Arrange ---
    $assignment = new OutboxAssignment(12, [4]);

    $publisher = Mockery::mock(PublishOutbox::class);
    $publisher->expects('stop')->once();
    $publisher->allows('__invoke')->with($assignment)->andReturnTrue();

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldNotReceive('report');

    $command = Mockery::mock(PublishLanesCommand::class)
        ->makePartial()
        ->shouldAllowMockingProtectedMethods();
    $command->allows('readAssignment')->andReturn($assignment);
    $command->expects('trap')
        ->once()
        ->withArgs(function (Closure $signals, callable $handler): bool {
            expect($signals())->toBe([SIGINT, SIGTERM, SIGQUIT]);

            $handler(SIGTERM);

            return true;
        });

    // --- Act ---
    $exitCode = $command->handle($publisher, $exceptions);

    // --- Assert ---
    expect($exitCode)->toBe(PublishLanesCommand::SUCCESS);
});
