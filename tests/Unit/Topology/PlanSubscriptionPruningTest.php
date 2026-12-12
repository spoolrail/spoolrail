<?php

declare(strict_types=1);

use Spoolrail\Spoolrail\Connection;
use Spoolrail\Spoolrail\Contracts\CanManageTopology;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\TopologyException;
use Spoolrail\Spoolrail\SpoolrailManager;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionRegistry;
use Spoolrail\Spoolrail\Tests\Fixtures\RecordingMessageHandler;
use Spoolrail\Spoolrail\Topology\OwnershipPrefix;
use Spoolrail\Spoolrail\Topology\PlanSubscriptionPruning;
use Spoolrail\Spoolrail\Topology\SubscriptionPruningPlan;

test('requires an ownership prefix before discovering owned receive-side resources', function (): void {
    config()->set('spoolrail.prefix');

    $topology = Mockery::mock(CanManageTopology::class);
    $topology->shouldNotReceive('undeclaredSubscriptionResourceNames');

    $connection = Mockery::mock(Connection::class);
    $connection->expects('topology')->once()->andReturn($topology);

    $manager = Mockery::mock(SpoolrailManager::class);
    $manager->expects('connection')->once()->with('managed')->andReturn($connection);

    $plan = new PlanSubscriptionPruning(
        $manager,
        new SubscriptionRegistry,
        app(OwnershipPrefix::class),
    );

    expect(fn (): SubscriptionPruningPlan => $plan('managed', null))
        ->toThrow(ConfigurationException::class);
});

test('plans formerly valid prefix cleanup without deleting before application', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.prefix', 'current-app');
    $formerPrefix = 'GoOg'.str_repeat('a', 25);

    $topology = Mockery::mock(CanManageTopology::class);
    $topology->expects('undeclaredSubscriptionResourceNames')
        ->once()
        ->with([], $formerPrefix)
        ->andReturn(["$formerPrefix--orders"]);
    $topology->shouldNotReceive('deleteSubscription');

    $connection = Mockery::mock(Connection::class);
    $connection->expects('topology')->once()->andReturn($topology);

    $manager = Mockery::mock(SpoolrailManager::class);
    $manager->expects('connection')->once()->with('managed')->andReturn($connection);

    // --- Act ---
    $pruningPlan = (new PlanSubscriptionPruning(
        $manager,
        new SubscriptionRegistry,
        app(OwnershipPrefix::class),
    ))('managed', $formerPrefix);

    // --- Assert ---
    expect($pruningPlan->ownershipPrefix)->toBe($formerPrefix);
    expect($pruningPlan->resourceNames)->toBe(["$formerPrefix--orders"]);
});

test('plans pruning when the selected connection has no declarations while protecting same-driver sibling subscriptions', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.prefix', 'current-app');

    $subscriptions = new SubscriptionRegistry;
    $sibling = $subscriptions->subscribe('orders', 'sibling-orders', RecordingMessageHandler::class)
        ->onConnection('sibling');
    $subscriptions->subscribe('orders', 'other-driver-orders', RecordingMessageHandler::class)
        ->onConnection('other');

    $topology = Mockery::mock(CanManageTopology::class);
    $topology->expects('undeclaredSubscriptionResourceNames')
        ->once()
        ->with([$sibling], 'current-app')
        ->andReturn(['current-app--old-orders']);
    $topology->shouldNotReceive('deleteSubscription');

    $connection = Mockery::mock(Connection::class);
    $connection->expects('topology')->once()->andReturn($topology);

    $manager = Mockery::mock(SpoolrailManager::class);
    $manager->expects('connection')->once()->with('primary')->andReturn($connection);
    $manager->expects('defaultConnectionName')->once()->andReturn('primary');
    $manager->expects('driverName')->once()->with('primary')->andReturn('rabbitmq');
    $manager->expects('driverName')->once()->with('sibling')->andReturn('rabbitmq');
    $manager->expects('driverName')->once()->with('other')->andReturn('snssqs');

    $plan = new PlanSubscriptionPruning(
        $manager,
        $subscriptions,
        app(OwnershipPrefix::class),
    );

    // --- Act ---
    $pruningPlan = $plan('primary', null);

    // --- Assert ---
    expect($pruningPlan->ownershipPrefix)->toBe('current-app');
    expect($pruningPlan->resourceNames)->toBe(['current-app--old-orders']);
    expect($pruningPlan->hasDeclaredSubscriptions)->toBeFalse();
    expect($pruningPlan->hasProtectedSubscriptions)->toBeTrue();
});

test('plans pruning with no protected subscriptions when no subscriptions are declared anywhere', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.prefix', 'current-app');

    $topology = Mockery::mock(CanManageTopology::class);
    $topology->expects('undeclaredSubscriptionResourceNames')
        ->once()
        ->with([], 'current-app')
        ->andReturn(['current-app--old-orders']);
    $topology->shouldNotReceive('deleteSubscription');

    $connection = Mockery::mock(Connection::class);
    $connection->expects('topology')->once()->andReturn($topology);

    $manager = Mockery::mock(SpoolrailManager::class);
    $manager->expects('connection')->once()->with('managed')->andReturn($connection);

    $plan = new PlanSubscriptionPruning(
        $manager,
        new SubscriptionRegistry,
        app(OwnershipPrefix::class),
    );

    // --- Act ---
    $pruningPlan = $plan('managed', null);

    // --- Assert ---
    expect($pruningPlan->ownershipPrefix)->toBe('current-app');
    expect($pruningPlan->resourceNames)->toBe(['current-app--old-orders']);
    expect($pruningPlan->hasDeclaredSubscriptions)->toBeFalse();
    expect($pruningPlan->hasProtectedSubscriptions)->toBeFalse();
});

test('refuses an unmanaged connection and a current prefix supplied as retired', function (): void {
    config()->set('spoolrail.prefix', 'current-app');

    $unmanagedConnection = Mockery::mock(Connection::class);
    $unmanagedConnection->expects('topology')->once()->andReturnNull();
    $managedConnection = Mockery::mock(Connection::class);
    $managedConnection->expects('topology')->once()->andReturn(Mockery::mock(CanManageTopology::class));

    $manager = Mockery::mock(SpoolrailManager::class);
    $manager->expects('connection')->once()->with('array')->andReturn($unmanagedConnection);
    $manager->expects('connection')->once()->with('managed')->andReturn($managedConnection);

    $plan = new PlanSubscriptionPruning(
        $manager,
        new SubscriptionRegistry,
        app(OwnershipPrefix::class),
    );

    expect(fn (): SubscriptionPruningPlan => $plan('array', null))
        ->toThrow(TopologyException::class, 'does not provide package-managed topology');
    expect(fn (): SubscriptionPruningPlan => $plan('managed', 'current-app'))
        ->toThrow(ConfigurationException::class, 'is current and cannot be supplied as a retired prefix');
});

test('protects declared subscriptions on sibling connections using the same driver', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.prefix', 'current-app');

    $subscriptions = new SubscriptionRegistry;
    $primary = $subscriptions->subscribe('orders', 'primary-orders', RecordingMessageHandler::class)
        ->onConnection('primary');
    $sibling = $subscriptions->subscribe('orders', 'sibling-orders', RecordingMessageHandler::class)
        ->onConnection('sibling');
    $subscriptions->subscribe('orders', 'other-driver-orders', RecordingMessageHandler::class)
        ->onConnection('other');

    $topology = Mockery::mock(CanManageTopology::class);
    $topology->expects('undeclaredSubscriptionResourceNames')
        ->once()
        ->with([$primary, $sibling], 'current-app')
        ->andReturn(['current-app--old-orders']);

    $connection = Mockery::mock(Connection::class);
    $connection->expects('topology')->once()->andReturn($topology);

    $manager = Mockery::mock(SpoolrailManager::class);
    $manager->expects('connection')->once()->with('primary')->andReturn($connection);
    $manager->expects('defaultConnectionName')->once()->andReturn('primary');
    $manager->expects('driverName')->once()->with('primary')->andReturn('rabbitmq');
    $manager->expects('driverName')->once()->with('sibling')->andReturn('rabbitmq');
    $manager->expects('driverName')->once()->with('other')->andReturn('snssqs');

    $plan = new PlanSubscriptionPruning(
        $manager,
        $subscriptions,
        app(OwnershipPrefix::class),
    );

    // --- Act ---
    $pruningPlan = $plan('primary', null);

    // --- Assert ---
    expect($pruningPlan->ownershipPrefix)->toBe('current-app');
    expect($pruningPlan->resourceNames)->toBe(['current-app--old-orders']);
    expect($pruningPlan->hasDeclaredSubscriptions)->toBeTrue();
    expect($pruningPlan->hasProtectedSubscriptions)->toBeTrue();
});

test('refuses to prune when another declared subscription references an undefined connection', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.prefix', 'current-app');

    $subscriptions = new SubscriptionRegistry;
    $subscriptions->subscribe('orders', 'missing-orders', RecordingMessageHandler::class)
        ->onConnection('missing');

    $topology = Mockery::mock(CanManageTopology::class);
    $topology->shouldNotReceive('undeclaredSubscriptionResourceNames');

    $connection = Mockery::mock(Connection::class);
    $connection->expects('topology')->once()->andReturn($topology);

    $manager = Mockery::mock(SpoolrailManager::class);
    $manager->expects('connection')->once()->with('primary')->andReturn($connection);
    $manager->expects('defaultConnectionName')->once()->andReturn('primary');
    $manager->expects('driverName')->once()->with('primary')->andReturn('rabbitmq');
    $manager->expects('driverName')
        ->once()
        ->with('missing')
        ->andThrow(ConfigurationException::undefinedConnection('missing'));

    $plan = new PlanSubscriptionPruning(
        $manager,
        $subscriptions,
        app(OwnershipPrefix::class),
    );

    // --- Act & Assert ---
    expect(fn (): SubscriptionPruningPlan => $plan('primary', null))
        ->toThrow(ConfigurationException::class, 'Spoolrail connection [missing] is not defined.');
});
