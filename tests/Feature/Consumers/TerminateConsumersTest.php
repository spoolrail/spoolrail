<?php

declare(strict_types=1);

use Illuminate\Contracts\Debug\ExceptionHandler;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Spoolrail\Spoolrail\Subscriptions\TerminationSignal;

test('signals consumers on the current host to terminate', function (): void {
    // --- Arrange ---
    $signal = Mockery::mock(TerminationSignal::class);
    $signal->expects('broadcast')->once();
    app()->instance(TerminationSignal::class, $signal);

    // --- Act ---
    $command = $this->artisan('spoolrail:terminate');

    // --- Assert ---
    $command->expectsOutputToContain('Signaling Spoolrail consumers on this host to terminate.')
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
