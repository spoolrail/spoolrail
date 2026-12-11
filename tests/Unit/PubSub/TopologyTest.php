<?php

declare(strict_types=1);

use Google\ApiCore\Serializer;
use Google\Cloud\Core\Exception\NotFoundException;
use Google\Cloud\Core\Exception\ServiceException;
use Google\Cloud\PubSub\PubSubClient;
use Google\Cloud\PubSub\Subscription as PubSubSubscription;
use Google\Cloud\PubSub\Topic;
use Google\Cloud\PubSub\V1\BigQueryConfig;
use Google\Cloud\PubSub\V1\BigtableConfig;
use Google\Cloud\PubSub\V1\CloudStorageConfig;
use Google\Cloud\PubSub\V1\PushConfig;
use Google\Cloud\PubSub\V1\Subscription as PubSubSubscriptionMessage;
use Google\Rpc\Code;
use Spoolrail\Spoolrail\Contracts\TopologyPlan;
use Spoolrail\Spoolrail\Exceptions\TopologyException;
use Spoolrail\Spoolrail\PubSub\ConnectionConfig;
use Spoolrail\Spoolrail\PubSub\Topology;
use Spoolrail\Spoolrail\Subscriptions\Subscription;
use Spoolrail\Spoolrail\Tests\Fixtures\RecordingMessageHandler;

test('rejects a same-named subscription attached to another topic', function (): void {
    // --- Arrange ---
    $topic = Mockery::mock(Topic::class);
    $topic->expects('info')->once()->andReturn([
        'name' => 'projects/spoolrail/topics/orders',
    ]);

    $subscription = Mockery::mock(PubSubSubscription::class);
    $subscription->expects('info')->once()->andReturn([
        'name' => 'projects/spoolrail/subscriptions/warehouse--warehouse-orders',
        'topic' => 'projects/spoolrail/topics/returns',
        'enableMessageOrdering' => true,
        'enableExactlyOnceDelivery' => true,
    ]);

    $client = Mockery::mock(PubSubClient::class);
    $client->expects('topic')->once()->andReturn($topic);
    $client->expects('subscription')->once()->with('warehouse--warehouse-orders', 'orders')->andReturn($subscription);

    // --- Act & Assert ---
    expect(fn (): TopologyPlan => pubSubTopology($client)->planSync(
        [pubSubSubscription()],
        'warehouse',
    ))->toThrow(
        TopologyException::class,
        'must belong to topic [projects/spoolrail/topics/orders]',
    );
});

test('rejects a same-named subscription configured for non-pull delivery', function (array $deliveryFields): void {
    // --- Arrange ---
    $topic = Mockery::mock(Topic::class);
    $topic->expects('info')->once()->andReturn([
        'name' => 'projects/spoolrail/topics/orders',
    ]);

    $subscription = Mockery::mock(PubSubSubscription::class);
    $subscription->expects('info')->once()->andReturn((new Serializer)->encodeMessage(
        new PubSubSubscriptionMessage([
            'name' => 'projects/spoolrail/subscriptions/warehouse--warehouse-orders',
            'topic' => 'projects/spoolrail/topics/orders',
            'enable_message_ordering' => true,
            'enable_exactly_once_delivery' => true,
            ...$deliveryFields,
        ]),
    ));

    $client = Mockery::mock(PubSubClient::class);
    $client->expects('topic')->once()->andReturn($topic);
    $client->expects('subscription')->once()->with('warehouse--warehouse-orders', 'orders')->andReturn($subscription);

    // --- Act & Assert ---
    expect(fn (): TopologyPlan => pubSubTopology($client)->planSync(
        [pubSubSubscription()],
        'warehouse',
    ))->toThrow(
        TopologyException::class,
        'must use pull delivery',
    );
})->with([
    'push' => [['push_config' => new PushConfig(['push_endpoint' => 'https://example.com/pubsub'])]],
    'BigQuery' => [['bigquery_config' => new BigQueryConfig(['table' => 'spoolrail.analytics.orders'])]],
    'Cloud Storage' => [['cloud_storage_config' => new CloudStorageConfig(['bucket' => 'spoolrail-archive'])]],
    'Bigtable' => [['bigtable_config' => new BigtableConfig(['table' => 'projects/spoolrail/instances/main/tables/orders'])]],
    'detached' => [['detached' => true]],
]);

test('requests a fresh synchronization after a transient discovery failure', function (): void {
    // --- Arrange ---
    $failure = new ServiceException('Service unavailable.', Code::UNAVAILABLE);
    $topic = Mockery::mock(Topic::class);
    $topic->expects('info')->once()->andThrow($failure);
    $client = Mockery::mock(PubSubClient::class);
    $client->expects('topic')->once()->with('orders')->andReturn($topic);
    $topology = pubSubTopology($client);

    // --- Act ---
    $caught = null;

    try {
        $topology->planSync([pubSubSubscription()], 'warehouse');
    } catch (TopologyException $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught)->toBeInstanceOf(TopologyException::class);
    expect($caught?->retryable)->toBeTrue();
    expect($caught?->getPrevious())->toBe($failure);
});

test('ignores Code::NOT_FOUND when deleting a Pub/Sub subscription but surfaces Code::UNIMPLEMENTED', function (): void {
    $missing = Mockery::mock(PubSubSubscription::class);
    $missing->expects('delete')->once()->andThrow(new NotFoundException('Subscription not found.', Code::NOT_FOUND));
    $missingClient = Mockery::mock(PubSubClient::class);
    $missingClient->expects('subscription')->once()->with('warehouse-old')->andReturn($missing);

    pubSubTopology($missingClient)->deleteSubscription('warehouse-old');

    $unimplemented = Mockery::mock(PubSubSubscription::class);
    $unimplemented->expects('delete')->once()->andThrow(new NotFoundException('Unimplemented.', Code::UNIMPLEMENTED));
    $unimplementedClient = Mockery::mock(PubSubClient::class);
    $unimplementedClient->expects('subscription')->once()->with('warehouse-old')->andReturn($unimplemented);

    expect(fn () => pubSubTopology($unimplementedClient)->deleteSubscription('warehouse-old'))
        ->toThrow(TopologyException::class, 'deleting subscription [warehouse-old]');
});

test('masks Code::NOT_FOUND strictly on final topic delete and never on subscriptions or Code::UNIMPLEMENTED', function (): void {
    // 1. Final delete with Code::NOT_FOUND is masked
    $alreadyDeletedTopic = Mockery::mock(Topic::class);
    $alreadyDeletedTopic->expects('info')->once()->andReturn(['name' => 'projects/spoolrail/topics/orders']);
    $alreadyDeletedTopic->expects('subscriptions')->once()->andReturn([]);
    $alreadyDeletedTopic->expects('delete')->once()->andThrow(new NotFoundException('Already deleted.', Code::NOT_FOUND));
    $clientA = Mockery::mock(PubSubClient::class);
    $clientA->expects('topic')->once()->with('orders')->andReturn($alreadyDeletedTopic);

    pubSubTopology($clientA)->deleteTopic('orders');

    // 2. Final delete with Code::UNIMPLEMENTED is NOT masked
    $unimplementedTopic = Mockery::mock(Topic::class);
    $unimplementedTopic->expects('info')->once()->andReturn(['name' => 'projects/spoolrail/topics/orders']);
    $unimplementedTopic->expects('subscriptions')->once()->andReturn([]);
    $unimplementedTopic->expects('delete')->once()->andThrow(new NotFoundException('Unimplemented.', Code::UNIMPLEMENTED));
    $clientB = Mockery::mock(PubSubClient::class);
    $clientB->expects('topic')->once()->with('orders')->andReturn($unimplementedTopic);

    expect(fn () => pubSubTopology($clientB)->deleteTopic('orders'))
        ->toThrow(TopologyException::class, 'deleting topic [orders]');

    // 3. subscriptions() throwing NotFoundException is NOT masked
    $subscriptionsNotFoundTopic = Mockery::mock(Topic::class);
    $subscriptionsNotFoundTopic->expects('info')->once()->andReturn(['name' => 'projects/spoolrail/topics/orders']);
    $subscriptionsNotFoundTopic->expects('subscriptions')->once()->andThrow(new NotFoundException('Missing during list.', Code::NOT_FOUND));
    $subscriptionsNotFoundTopic->shouldNotReceive('delete');
    $clientC = Mockery::mock(PubSubClient::class);
    $clientC->expects('topic')->once()->with('orders')->andReturn($subscriptionsNotFoundTopic);

    expect(fn () => pubSubTopology($clientC)->deleteTopic('orders'))
        ->toThrow(TopologyException::class, 'deleting topic [orders]');
});

test('finds only undeclared application-owned subscriptions', function (): void {
    // --- Arrange ---
    $current = Mockery::mock(PubSubSubscription::class);
    $current->expects('name')->andReturn('projects/spoolrail/subscriptions/warehouse--current-orders');
    $undeclared = Mockery::mock(PubSubSubscription::class);
    $undeclared->expects('name')->andReturn('projects/spoolrail/subscriptions/warehouse--old-orders');
    $siblingPrefix = Mockery::mock(PubSubSubscription::class);
    $siblingPrefix->expects('name')->andReturn('projects/spoolrail/subscriptions/warehouse-v2--orders');
    $foreign = Mockery::mock(PubSubSubscription::class);
    $foreign->expects('name')->andReturn('projects/spoolrail/subscriptions/billing--orders');
    $client = Mockery::mock(PubSubClient::class);
    $client->expects('subscriptions')->once()->andReturn([$current, $undeclared, $siblingPrefix, $foreign]);

    // --- Act ---
    $resources = pubSubTopology($client)->undeclaredSubscriptionResourceNames(
        [pubSubSubscription('orders', 'current-orders')],
        'warehouse',
    );

    // --- Assert ---
    expect($resources)->toBe(['warehouse--old-orders']);
});

function pubSubTopology(PubSubClient $client): Topology
{
    return new Topology(
        new ConnectionConfig('pubsub', [
            'project_id' => 'spoolrail',
        ]),
        $client,
    );
}

function pubSubSubscription(
    string $topic = 'orders',
    string $name = 'warehouse-orders',
): Subscription {
    return new Subscription(
        $topic,
        $name,
        RecordingMessageHandler::class,
        static function (): void {},
    );
}
