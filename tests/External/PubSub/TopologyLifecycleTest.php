<?php

declare(strict_types=1);

use Illuminate\Console\Command;
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\PubSub\ResourceName;
use Spoolrail\Spoolrail\SpoolrailManager;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionRegistry;
use Spoolrail\Spoolrail\Tests\Concerns\InteractsWithExternalPubSub;
use Spoolrail\Spoolrail\Tests\Fixtures\RecordingMessageHandler;

uses(InteractsWithExternalPubSub::class);

test('synchronizes, reconciles, prunes, and deletes Google Pub/Sub topology', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.pubsub.exactly_once', false);
    config()->set('spoolrail.connections.pubsub.acknowledgment_deadline', 30);
    app(SpoolrailManager::class)->forgetConnection('pubsub');

    $primary = $this->externalSubscriptionName('primary');
    $secondary = $this->externalSubscriptionName('secondary');

    Spoolrail::subscribe($this->externalTopic, $primary, RecordingMessageHandler::class)
        ->onConnection('pubsub');
    Spoolrail::subscribe($this->externalTopic, $secondary, RecordingMessageHandler::class)
        ->onConnection('pubsub');

    // --- Act & Assert: create and idempotent re-sync ---
    $firstSync = $this->artisan('spoolrail:ensure-topology')->run();
    $secondSync = $this->artisan('spoolrail:ensure-topology')->run();
    $primaryInfo = $this->externalPubSubSubscription($primary)->info();

    expect($firstSync)->toBe(Command::SUCCESS);
    expect($secondSync)->toBe(Command::SUCCESS);
    expect($primaryInfo)->toMatchArray([
        'enableMessageOrdering' => true,
        'ackDeadlineSeconds' => 30,
    ]);
    expect($primaryInfo['enableExactlyOnceDelivery'] ?? false)->toBeFalse();
    expect($this->externalPubSubSubscription($secondary)->exists())->toBeTrue();

    // --- Act & Assert: in-place exactly-once and acknowledgment deadline reconciliation ---
    config()->set('spoolrail.connections.pubsub.exactly_once', true);
    config()->set('spoolrail.connections.pubsub.acknowledgment_deadline', 45);
    app(SpoolrailManager::class)->forgetConnection('pubsub');

    $reconcile = $this->artisan('spoolrail:ensure-topology')->run();

    expect($reconcile)->toBe(Command::SUCCESS);
    expect($this->externalPubSubSubscription($primary)->reload())->toMatchArray([
        'enableMessageOrdering' => true,
        'enableExactlyOnceDelivery' => true,
        'ackDeadlineSeconds' => 45,
    ]);

    // --- Act & Assert: prune undeclared subscription ---
    app()->instance(SubscriptionRegistry::class, new SubscriptionRegistry);
    Spoolrail::subscribe($this->externalTopic, $primary, RecordingMessageHandler::class)
        ->onConnection('pubsub');

    $secondaryPhysical = ResourceName::subscription($this->externalPrefix, $secondary);
    $pruneSecondary = $this->artisan('spoolrail:prune-subscriptions', [
        '--connection' => 'pubsub',
        '--force' => true,
    ])
        ->expectsOutputToContain("Deleted subscription resource [$secondaryPhysical].")
        ->run();

    expect($pruneSecondary)->toBe(Command::SUCCESS);
    expect($this->externalPubSubSubscription($primary)->exists())->toBeTrue();
    expect($this->externalPubSubSubscription($secondary)->exists())->toBeFalse();

    // --- Act & Assert: refuse topic deletion while subscribed, then delete after pruning ---
    $deleteWhileSubscribed = $this->artisan('spoolrail:delete-topic', [
        'topic' => $this->externalTopic,
        '--connection' => 'pubsub',
    ])
        ->expectsOutputToContain('while it has subscriptions')
        ->run();

    expect($deleteWhileSubscribed)->toBe(Command::FAILURE);

    app()->instance(SubscriptionRegistry::class, new SubscriptionRegistry);

    $prunePrimary = $this->artisan('spoolrail:prune-subscriptions', [
        '--connection' => 'pubsub',
        '--force' => true,
    ])->run();
    $deleteTopic = $this->artisan('spoolrail:delete-topic', [
        'topic' => $this->externalTopic,
        '--connection' => 'pubsub',
    ])
        ->expectsOutputToContain("Deleted topic [$this->externalTopic] from connection [pubsub].")
        ->run();

    expect($prunePrimary)->toBe(Command::SUCCESS);
    expect($deleteTopic)->toBe(Command::SUCCESS);
    expect($this->externalPubSubSubscription($primary)->exists())->toBeFalse();
    expect($this->externalPubSubTopic()->exists())->toBeFalse();
});
