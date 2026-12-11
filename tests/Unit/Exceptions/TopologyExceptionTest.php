<?php

declare(strict_types=1);

use Spoolrail\Spoolrail\Exceptions\TopologyException;

test('marks retryable topology failures explicitly and defaults to non-retryable', function (): void {
    $cause = new RuntimeException('Temporary broker error.');

    $nonRetryable = new TopologyException('Incompatible queue.', $cause);
    $retryable = TopologyException::retryable('Broker throttled sync.', $cause);

    expect($nonRetryable->retryable)->toBeFalse();
    expect($nonRetryable->failuresByConnection)->toBe([]);
    expect($retryable->retryable)->toBeTrue();
    expect($retryable->getPrevious())->toBe($cause);
});

test('aggregates per-connection failures on preflight errors', function (): void {
    // --- Arrange ---
    $rabbitFailure = new TopologyException('RabbitMQ broker unreachable.');
    $awsFailure = new TopologyException('AWS topic incompatible.');

    // --- Act ---
    $exception = TopologyException::preflightFailed([
        'rabbitmq' => $rabbitFailure,
        'snssqs' => $awsFailure,
    ]);

    // --- Assert ---
    expect($exception->retryable)->toBeFalse();
    expect($exception->failuresByConnection)->toBe([
        'rabbitmq' => $rabbitFailure,
        'snssqs' => $awsFailure,
    ]);
    expect($exception->getMessage())->toBe(
        "Spoolrail topology preflight failed:\n- [rabbitmq] RabbitMQ broker unreachable.\n- [snssqs] AWS topic incompatible.",
    );
});
