<?php

declare(strict_types=1);

use Illuminate\Contracts\Debug\ExceptionHandler;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Spoolrail\Spoolrail\Subscriptions\TerminationSignal;

test('broadcasts a package termination generation', function (): void {
    // --- Arrange ---
    $signal = Mockery::mock(TerminationSignal::class);
    $signal->expects('broadcast')->once();
    app()->instance(TerminationSignal::class, $signal);

    // --- Act ---
    $command = $this->artisan('spoolrail:terminate');

    // --- Assert ---
    $command->expectsOutputToContain('Broadcasting Spoolrail consumer termination signal.')
        ->assertSuccessful();
});

test('reports and renders spoolrail errors when broadcasting termination fails', function (): void {
    // --- Arrange ---
    $failure = ConsumerException::terminationSignalWasNotStored();
    $signal = Mockery::mock(TerminationSignal::class);
    $signal->expects('broadcast')->once()->andThrow($failure);
    app()->instance(TerminationSignal::class, $signal);

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->expects('report')->once()->with($failure);
    app()->instance(ExceptionHandler::class, $exceptions);

    // --- Act / Assert ---
    $this->artisan('spoolrail:terminate')
        ->expectsOutputToContain('Spoolrail could not store the consumer termination signal.')
        ->assertFailed();
});
