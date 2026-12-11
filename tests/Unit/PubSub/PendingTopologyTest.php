<?php

declare(strict_types=1);

use Google\Cloud\Core\Exception\ConflictException;
use Google\Cloud\Core\Exception\ServiceException;
use Google\Cloud\PubSub\Subscription as PubSubSubscription;
use Google\Cloud\PubSub\Topic;
use Google\Rpc\Code;
use Spoolrail\Spoolrail\Exceptions\TopologyException;
use Spoolrail\Spoolrail\PubSub\PendingTopology;

test('requests a fresh synchronization after a transient topology failure', function (): void {
    // --- Arrange ---
    $failure = new ServiceException('Service unavailable.', Code::UNAVAILABLE);
    $subscription = Mockery::mock(PubSubSubscription::class);
    $subscription->expects('name')->once()->andReturn('projects/spoolrail/subscriptions/warehouse-orders');
    $subscription->expects('update')->once()->andThrow($failure);
    $plan = new PendingTopology;
    $plan->updateSubscription($subscription, [
        'enableExactlyOnceDelivery' => true,
        'ackDeadlineSeconds' => 30,
    ]);

    // --- Act ---
    $caught = null;

    try {
        $plan->apply();
    } catch (TopologyException $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught)->toBeInstanceOf(TopologyException::class);
    expect($caught?->retryable)->toBeTrue();
    expect($caught?->getPrevious())->toBe($failure);
});

test('fails topology application immediately after a permanent refusal', function (): void {
    // --- Arrange ---
    $failure = new ServiceException('Permission denied.', Code::PERMISSION_DENIED);
    $subscription = Mockery::mock(PubSubSubscription::class);
    $subscription->expects('name')->once()->andReturn('projects/spoolrail/subscriptions/warehouse-orders');
    $subscription->expects('update')->once()->andThrow($failure);
    $plan = new PendingTopology;
    $plan->updateSubscription($subscription, [
        'enableExactlyOnceDelivery' => true,
        'ackDeadlineSeconds' => 30,
    ]);

    // --- Act ---
    $caught = null;

    try {
        $plan->apply();
    } catch (TopologyException $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught)->toBeInstanceOf(TopologyException::class);
    expect($caught?->retryable)->toBeFalse();
    expect($caught?->getPrevious())->toBe($failure);
    expect($caught?->getMessage())->toContain('updating subscription');
});

test('ignores a concurrent already-exists conflict when creating a topic', function (): void {
    $topic = Mockery::mock(Topic::class);
    $topic->expects('name')->once()->andReturn('projects/spoolrail/topics/orders');
    $topic->expects('create')->once()->andThrow(new ConflictException('Topic already exists.', Code::ALREADY_EXISTS));

    $plan = new PendingTopology;
    $plan->addTopic($topic);

    $plan->apply();
});

test('requests a retry when creating a subscription hits a concurrent already-exists conflict', function (): void {
    // --- Arrange ---
    $conflict = new ConflictException('Subscription already exists.', Code::ALREADY_EXISTS);
    $subscription = Mockery::mock(PubSubSubscription::class);
    $subscription->expects('name')->twice()->andReturn('projects/spoolrail/subscriptions/warehouse-orders');
    $subscription->expects('create')->once()->andThrow($conflict);
    $plan = new PendingTopology;
    $plan->addSubscription($subscription, true, true, 30);

    // --- Act ---
    $caught = null;

    try {
        $plan->apply();
    } catch (TopologyException $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught)->toBeInstanceOf(TopologyException::class);
    expect($caught?->retryable)->toBeTrue();
    expect($caught?->getPrevious())->toBe($conflict);
});
