<?php

declare(strict_types=1);

use Illuminate\Contracts\Debug\ExceptionHandler;
use Spoolrail\Spoolrail\Contracts\CanManageTopology;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\TopologyException;
use Spoolrail\Spoolrail\Topology\DeleteTopic;
use Spoolrail\Spoolrail\Topology\PlanSubscriptionPruning;
use Spoolrail\Spoolrail\Topology\SubscriptionPruningPlan;
use Spoolrail\Spoolrail\Topology\SyncTopology;

test('reports and renders per-connection preflight failures and full cause chains in ensure-topology', function (): void {
    // --- Arrange ---
    $syncTopology = Mockery::mock(SyncTopology::class);
    $syncTopology->expects('__invoke')->once()->andThrow(TopologyException::preflightFailed([
        'rabbitmq' => TopologyException::retryable(
            'RabbitMQ connection [rabbitmq] Management API request failed while inspecting overview.',
            new RuntimeException(
                'Transport failed.',
                previous: new RuntimeException('Connection refused.'),
            ),
        ),
        'aws' => ConfigurationException::snsSqsSetting('aws', 'region', 'must be a non-empty string'),
    ]));
    app()->instance(SyncTopology::class, $syncTopology);

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->expects('report')->once()->with(Mockery::type(TopologyException::class));
    app()->instance(ExceptionHandler::class, $exceptions);

    // --- Act / Assert ---
    $this->artisan('spoolrail:ensure-topology')
        ->expectsOutputToContain('Spoolrail topology preflight failed.')
        ->expectsOutputToContain('[rabbitmq] RabbitMQ connection [rabbitmq] Management API request failed while inspecting overview. (Transport failed. -> Connection refused.)')
        ->expectsOutputToContain('[aws] SNS/SQS connection [aws] setting [region] must be a non-empty string.')
        ->assertFailed();
});

test('rethrows spoolrail errors when verbose output is requested without pre-reporting', function (): void {
    // --- Arrange ---
    $failure = TopologyException::operationFailed(
        'AWS',
        'deleting SNS topic [orders]',
        new RuntimeException('Access denied.'),
    );
    $syncTopology = Mockery::mock(SyncTopology::class);
    $syncTopology->expects('__invoke')->once()->andThrow($failure);
    app()->instance(SyncTopology::class, $syncTopology);

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldNotReceive('report');
    app()->instance(ExceptionHandler::class, $exceptions);

    // --- Act / Assert ---
    expect(fn () => $this->artisan('spoolrail:ensure-topology', ['-v' => true])->run())
        ->toThrow($failure);
});

test('does not swallow unexpected non-spoolrail errors in ensure-topology', function (): void {
    $syncTopology = Mockery::mock(SyncTopology::class);
    $syncTopology->expects('__invoke')->once()->andThrow(new RuntimeException('Unexpected bug.'));
    app()->instance(SyncTopology::class, $syncTopology);

    expect(fn () => $this->artisan('spoolrail:ensure-topology')->run())
        ->toThrow(RuntimeException::class, 'Unexpected bug.');
});

test('reports and renders topology errors with full cause chains in delete-topic', function (): void {
    // --- Arrange ---
    $deleteTopic = Mockery::mock(DeleteTopic::class);
    $deleteTopic->expects('__invoke')
        ->once()
        ->with('events', 'orders')
        ->andThrow(TopologyException::operationFailed(
            'AWS',
            'deleting SNS topic [orders]',
            new RuntimeException(
                'SNS request rejected.',
                previous: new RuntimeException('Access denied.'),
            ),
        ));
    app()->instance(DeleteTopic::class, $deleteTopic);

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->expects('report')->once()->with(Mockery::type(TopologyException::class));
    app()->instance(ExceptionHandler::class, $exceptions);

    // --- Act / Assert ---
    $this->artisan('spoolrail:delete-topic', [
        'topic' => 'orders',
        '--connection' => 'events',
    ])
        ->expectsOutputToContain('AWS topology operation failed while deleting SNS topic [orders]. (SNS request rejected. -> Access denied.)')
        ->assertFailed();
});

test('reports and renders topology errors during applying in prune-subscriptions', function (): void {
    // --- Arrange ---
    $topology = Mockery::mock(CanManageTopology::class);
    $topology->expects('deleteSubscription')
        ->once()
        ->with('app.stale-subscription')
        ->andThrow(TopologyException::operationFailed(
            'RabbitMQ',
            'deleting queue [app.stale-subscription]',
            new RuntimeException('Timeout.'),
        ));

    $plan = new SubscriptionPruningPlan(
        topology: $topology,
        ownershipPrefix: 'app',
        resourceNames: ['app.stale-subscription'],
    );

    $planner = Mockery::mock(PlanSubscriptionPruning::class);
    $planner->expects('__invoke')->once()->with('events', null)->andReturn($plan);
    app()->instance(PlanSubscriptionPruning::class, $planner);

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->expects('report')->once()->with(Mockery::type(TopologyException::class));
    app()->instance(ExceptionHandler::class, $exceptions);

    // --- Act / Assert ---
    $this->artisan('spoolrail:prune-subscriptions', [
        '--connection' => 'events',
        '--force' => true,
    ])
        ->expectsOutputToContain('RabbitMQ topology operation failed while deleting queue [app.stale-subscription]. (Timeout.)')
        ->assertFailed();
});
