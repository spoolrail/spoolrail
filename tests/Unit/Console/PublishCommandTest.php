<?php

declare(strict_types=1);

use Illuminate\Contracts\Debug\ExceptionHandler;
use Spoolrail\Spoolrail\Console\PublishCommand;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Outbox\OutboxDispatcher;

test('requests a cooperative stop for termination signals', function (): void {
    $dispatcher = Mockery::mock(OutboxDispatcher::class);
    $dispatcher->expects('stop')->once()->with(SIGTERM);
    $dispatcher->expects('__invoke')
        ->once()
        ->with(Mockery::type(Closure::class))
        ->andReturnTrue();

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldNotReceive('report');

    $command = Mockery::mock(PublishCommand::class)->makePartial();
    $command->expects('trap')
        ->once()
        ->withArgs(function (Closure $signals, callable $handler): bool {
            expect($signals())->toBe([SIGINT, SIGTERM, SIGQUIT]);

            $handler(SIGTERM);

            return true;
        });

    expect($command->handle($dispatcher, $exceptions))->toBe(PublishCommand::SUCCESS);
});

test('renders a concise error when outbox dispatch returns failure', function (): void {
    $dispatcher = Mockery::mock(OutboxDispatcher::class);
    $dispatcher->expects('__invoke')->once()->andReturnFalse();
    app()->instance(OutboxDispatcher::class, $dispatcher);

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldNotReceive('report');
    app()->instance(ExceptionHandler::class, $exceptions);

    $this->artisan('spoolrail:publish')
        ->expectsOutputToContain('One or more Spoolrail outbox publications failed.')
        ->assertFailed();
});

test('reports and renders spoolrail startup errors from outbox dispatch', function (): void {
    $failure = ConfigurationException::invalidOutboxExceptionCooldown();
    $dispatcher = Mockery::mock(OutboxDispatcher::class);
    $dispatcher->expects('__invoke')->once()->andThrow($failure);
    app()->instance(OutboxDispatcher::class, $dispatcher);

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->expects('report')->once()->with($failure);
    app()->instance(ExceptionHandler::class, $exceptions);

    $this->artisan('spoolrail:publish')
        ->expectsOutputToContain('Spoolrail outbox exception cooldown must be a non-negative integer.')
        ->assertFailed();
});
