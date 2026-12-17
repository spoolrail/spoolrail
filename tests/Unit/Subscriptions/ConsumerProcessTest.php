<?php

declare(strict_types=1);

use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Spoolrail\Spoolrail\Subscriptions\ConsumerProcess;
use Symfony\Component\Process\Process;

test('streams child output without retaining process buffers', function (): void {
    // --- Arrange ---
    $process = new Process([
        PHP_BINARY,
        '-r',
        'fwrite(STDOUT, "out"); fwrite(STDERR, "err");',
    ]);
    $consumer = new ConsumerProcess(
        ['warehouse-orders', 'billing-orders'],
        $process,
    );
    $output = '';

    // --- Act ---
    $consumer->start(function (string $chunk) use (&$output): void {
        $output .= $chunk;
    });

    while ($consumer->isRunning()) {
        usleep(1_000);
    }

    // --- Assert ---
    expect($output)->toContain('out');
    expect($output)->toContain('err');
    expect($process->getOutput())->toBe('');
    expect($process->getErrorOutput())->toBe('');
});

test('distinguishes a reported grouped failure from an abnormal process exit', function (): void {
    // --- Arrange ---
    $reported = new ConsumerProcess(
        ['warehouse-orders', 'billing-orders'],
        new Process([
            PHP_BINARY,
            '-r',
            'exit('.ConsumerProcess::REPORTED_FAILURE_EXIT_CODE.');',
        ]),
    );
    $abnormal = new ConsumerProcess(
        ['warehouse-orders', 'billing-orders'],
        new Process([PHP_BINARY, '-r', 'exit(1);']),
    );

    // --- Act ---
    $reported->start(static function (): void {});
    $abnormal->start(static function (): void {});

    while ($reported->isRunning() || $abnormal->isRunning()) {
        usleep(1_000);
    }

    // --- Assert ---
    expect($reported->succeeded())->toBeFalse();
    expect($abnormal->succeeded())->toBeFalse();
    expect($reported->unreportedFailure())->toBeNull();
    expect($abnormal->unreportedFailure())
        ->toBeInstanceOf(ConsumerException::class)
        ->getMessage()->toContain('warehouse-orders, billing-orders');
});

test('reports a clean exit code zero as succeeded', function (): void {
    // --- Arrange ---
    $process = new ConsumerProcess(
        ['warehouse-orders'],
        new Process([PHP_BINARY, '-r', 'exit(0);']),
    );

    // --- Act ---
    $process->start(static function (): void {});

    while ($process->isRunning()) {
        usleep(1_000);
    }

    // --- Assert ---
    expect($process->succeeded())->toBeTrue();
});
