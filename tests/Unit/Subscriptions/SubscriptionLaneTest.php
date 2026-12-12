<?php

declare(strict_types=1);

use Illuminate\Contracts\Queue\Queue;
use Spoolrail\Spoolrail\Subscriptions\Subscription;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionLane;

test('restores the initial retry delay after sixty stable seconds', function (): void {
    // --- Arrange ---
    $lane = new SubscriptionLane(
        Mockery::mock(Subscription::class),
        Mockery::mock(Queue::class),
    );
    $lane->receiveStarted();
    $lane->receiveFailed(0);
    $lane->receiveStarted();
    $lane->received([], 1);

    // --- Act ---
    $recovered = $lane->resetBackoffWhenStable(61);
    $lane->receiveStarted();
    $lane->receiveFailed(61);

    // --- Assert ---
    expect($recovered)->toBeTrue();
    expect($lane->mayReceive(61.9))->toBeFalse();
    expect($lane->mayReceive(62))->toBeTrue();
});

test('keeps backoff intact while an unconfirmed receive remains in flight', function (): void {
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
    $recoveredWhileInFlight = $lane->resetBackoffWhenStable(61);
    $lane->receiveFailed(61);

    // --- Assert ---
    expect($recoveredWhileInFlight)->toBeFalse();
    expect($lane->mayReceive(65.9))->toBeFalse();
    expect($lane->mayReceive(66))->toBeTrue();
});

test('restores the initial retry delay while a confirmed persistent receive stays open', function (): void {
    // --- Arrange ---
    $lane = new SubscriptionLane(
        Mockery::mock(Subscription::class),
        Mockery::mock(Queue::class),
    );
    $lane->receiveStarted();
    $lane->receiveFailed(0);
    $lane->receiveStarted();
    $lane->receiveConfirmed(1);

    // --- Act ---
    $beforeThreshold = $lane->resetBackoffWhenStable(60.9);
    $atThreshold = $lane->resetBackoffWhenStable(61);
    $lane->receiveFailed(61);

    // --- Assert ---
    expect($beforeThreshold)->toBeFalse();
    expect($atThreshold)->toBeTrue();
    expect($lane->mayReceive(61.9))->toBeFalse();
    expect($lane->mayReceive(62))->toBeTrue();
});
