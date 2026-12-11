<?php

declare(strict_types=1);

use Illuminate\Console\Command;
use Illuminate\Contracts\Debug\ExceptionHandler;

test('rejects a blank connection option', function (): void {
    $exitCode = $this->artisan('spoolrail:delete-topic', [
        'topic' => 'orders',
        '--connection' => ' ',
    ])
        ->expectsOutputToContain('The --connection option must name a Spoolrail connection.')
        ->run();

    expect($exitCode)->toBe(Command::FAILURE);
});

test('rejects a non-portable topic before resolving managed topology without reporting', function (): void {
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldNotReceive('report');
    app()->instance(ExceptionHandler::class, $exceptions);

    $exitCode = $this->artisan('spoolrail:delete-topic', [
        'topic' => 'orders.created',
        '--connection' => 'array',
    ])
        ->expectsOutputToContain('Topic [orders.created] must contain between 3 and 251 ASCII characters')
        ->run();

    expect($exitCode)->toBe(Command::FAILURE);
});

test('rejects a connection without package-managed topology', function (): void {
    $exitCode = $this->artisan('spoolrail:delete-topic', [
        'topic' => 'orders',
        '--connection' => 'array',
    ])
        ->expectsOutputToContain('Spoolrail connection [array] does not provide package-managed topology.')
        ->run();

    expect($exitCode)->toBe(Command::FAILURE);
});
