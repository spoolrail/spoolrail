<?php

declare(strict_types=1);

use Spoolrail\Spoolrail\Subscriptions\StartConsumerProcess;

test('starts a preflight check process with unlabeled output and consumer processes with grouped labels', function (): void {
    // --- Arrange ---
    $startProcess = new StartConsumerProcess(
        app(),
        dirname(__DIR__, 2).'/Fixtures/processes/echo-arguments.php',
    );
    $startProcess->ensureSupported();
    $preflightOutput = '';
    $consumerOutput = '';

    // --- Act ---
    $preflight = $startProcess->preflight(
        ['warehouse-orders', 'billing-orders'],
        function (string $chunk) use (&$preflightOutput): void {
            $preflightOutput .= $chunk;
        },
    );
    $consumer = $startProcess(
        ['warehouse-orders', 'billing-orders'],
        function (string $chunk) use (&$consumerOutput): void {
            $consumerOutput .= $chunk;
        },
    );

    while ($preflight->isRunning() || $consumer->isRunning()) {
        usleep(1_000);
    }

    // --- Assert ---
    expect($preflight->succeeded())->toBeTrue();
    expect($consumer->succeeded())->toBeTrue();
    expect($preflightOutput)->toBe(json_encode(
        ['spoolrail:consume', '--check', 'warehouse-orders', 'billing-orders'],
        JSON_THROW_ON_ERROR,
    ));
    expect($consumerOutput)->toBe(
        '[warehouse-orders,billing-orders] '.json_encode(
            ['spoolrail:consume', 'warehouse-orders', 'billing-orders'],
            JSON_THROW_ON_ERROR,
        ),
    );
});
