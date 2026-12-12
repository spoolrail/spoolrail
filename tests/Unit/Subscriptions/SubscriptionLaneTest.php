<?php

declare(strict_types=1);

use Illuminate\Contracts\Queue\Queue;
use Spoolrail\Spoolrail\Subscriptions\Subscription;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionLane;

test('restores the initial retry delay when a receive completes after sixty stable seconds', function (): void {
    // --- Arrange ---
    $lane = new SubscriptionLane(
        Mockery::mock(Subscription::class),
        Mockery::mock(Queue::class),
    );
    $lane->receiveStarted();
    $lane->receiveFailed(0);
    $lane->receiveStarted();
    $startedStable = $lane->received([], 1);

    // --- Act ---
    $lane->receiveStarted();
    $beforeThreshold = $lane->received([], 60.9);
    $lane->receiveStarted();
    $recovered = $lane->received([], 61);
    $lane->receiveStarted();
    $lane->receiveFailed(61);

    // --- Assert ---
    expect($startedStable)->toBeFalse();
    expect($beforeThreshold)->toBeFalse();
    expect($recovered)->toBeTrue();
    expect($lane->mayReceive(61.9))->toBeFalse();
    expect($lane->mayReceive(62))->toBeTrue();
});

test('keeps escalating backoff when a retry hangs for sixty seconds before failing', function (): void {
    // --- Arrange ---
    $lane = new SubscriptionLane(
        Mockery::mock(Subscription::class),
        Mockery::mock(Queue::class),
    );
    $lane->receiveStarted();
    $lane->receiveFailed(0);
    $lane->receiveStarted();
    $lane->received([], 1);
    $lane->receiveStarted();

    // --- Act ---
    $lane->receiveFailed(61);

    // --- Assert ---
    expect($lane->mayReceive(65.9))->toBeFalse();
    expect($lane->mayReceive(66))->toBeTrue();
});
