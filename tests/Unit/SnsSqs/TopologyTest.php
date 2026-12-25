<?php

declare(strict_types=1);

use Aws\Exception\AwsException;
use Aws\MockHandler;
use Aws\Result;
use Aws\Sns\SnsClient;
use Aws\Sqs\SqsClient;
use Aws\Sts\StsClient;
use GuzzleHttp\Psr7\Response;
use Spoolrail\Spoolrail\Contracts\TopologyPlan;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\TopologyException;
use Spoolrail\Spoolrail\SnsSqs\ConnectionConfig;
use Spoolrail\Spoolrail\SnsSqs\QueuePolicy;
use Spoolrail\Spoolrail\SnsSqs\Topology;
use Spoolrail\Spoolrail\Subscriptions\Subscription;
use Spoolrail\Spoolrail\Tests\Fixtures\RecordingMessageHandler;

test('plans before creating high-throughput FIFO resources and a raw fanout route', function (): void {
    // --- Arrange ---
    $snsCommands = [];
    $sqsCommands = [];
    $snsHandler = new MockHandler;
    $sns = new SnsClient(snsSqsTopologyClientOptions($snsHandler));
    $snsHandler->append(
        new AwsException(
            'Topic not found.',
            $sns->getCommand('GetTopicAttributes'),
            ['response' => new Response(404), 'code' => 'NotFound'],
        ),
        function ($command) use (&$snsCommands): Result {
            $snsCommands[] = [$command->getName(), $command->toArray()];

            return new Result([
                'TopicArn' => 'arn:aws:sns:us-east-1:123456789012:orders.fifo',
            ]);
        },
        function ($command) use (&$snsCommands): Result {
            $snsCommands[] = [$command->getName(), $command->toArray()];

            return new Result(['SubscriptionArn' => 'arn:aws:sns:subscription']);
        },
    );
    $sqsHandler = new MockHandler([
        sqsMissingQueueException(),
        sqsMissingQueueException(),
        function ($command) use (&$sqsCommands): Result {
            $sqsCommands[] = [$command->getName(), $command->toArray()];

            return new Result([
                'QueueUrl' => 'http://localhost:4566/123456789012/application-a--warehouse.fifo',
            ]);
        },
    ]);
    $stsHandler = new MockHandler([
        new Result(['Account' => '123456789012']),
    ]);
    $topology = snsSqsTopology($sns, $sqsHandler, $stsHandler);

    // --- Act ---
    $plan = $topology->planSync([snsSqsSubscription()], 'application-a');
    $commandsBeforeApply = [
        $snsHandler->getLastCommand()->getName(),
        $sqsHandler->getLastCommand()->getName(),
        $stsHandler->getLastCommand()->getName(),
    ];
    $plan->apply();

    // --- Assert ---
    expect($commandsBeforeApply)->toBe([
        'GetTopicAttributes',
        'GetQueueUrl',
        'GetCallerIdentity',
    ]);
    expect($snsCommands[0][0])->toBe('CreateTopic');
    expect($snsCommands[0][1]['Name'])->toBe('orders.fifo');
    expect($snsCommands[0][1]['Attributes'])->toBe([
        'FifoTopic' => 'true',
        'FifoThroughputScope' => 'MessageGroup',
    ]);
    expect($sqsCommands[0][0])->toBe('CreateQueue');
    expect($sqsCommands[0][1]['QueueName'])->toBe('application-a--warehouse.fifo');
    expect($sqsCommands[0][1]['Attributes'])->toMatchArray([
        'FifoQueue' => 'true',
        'DeduplicationScope' => 'messageGroup',
        'FifoThroughputLimit' => 'perMessageGroupId',
        'VisibilityTimeout' => '30',
    ]);
    expect($snsCommands[1][0])->toBe('Subscribe');
    expect($snsCommands[1][1])->toMatchArray([
        'TopicArn' => 'arn:aws:sns:us-east-1:123456789012:orders.fifo',
        'Protocol' => 'sqs',
        'Endpoint' => 'arn:aws:sqs:us-east-1:123456789012:application-a--warehouse.fifo',
        'Attributes' => ['RawMessageDelivery' => 'true'],
        'ReturnSubscriptionArn' => true,
    ]);

    $policy = json_decode(
        $sqsCommands[0][1]['Attributes']['Policy'],
        true,
        flags: JSON_THROW_ON_ERROR,
    );
    expect($policy['Statement'][0])->toMatchArray([
        'Sid' => 'SpoolrailSnsPublish',
        'Action' => 'sqs:SendMessage',
        'Resource' => 'arn:aws:sqs:us-east-1:123456789012:application-a--warehouse.fifo',
        'Condition' => [
            'ArnEquals' => [
                'aws:SourceArn' => 'arn:aws:sns:us-east-1:123456789012:orders.fifo',
            ],
        ],
    ]);
});

test('plans one shared topic with independent queues for multiple subscriptions', function (): void {
    // --- Arrange ---
    $snsCommands = [];
    $sqsCommands = [];
    $snsHandler = new MockHandler;
    $sns = new SnsClient(snsSqsTopologyClientOptions($snsHandler));
    $snsHandler->append(
        new AwsException(
            'Topic not found.',
            $sns->getCommand('GetTopicAttributes'),
            ['response' => new Response(404), 'code' => 'NotFound'],
        ),
        function ($command) use (&$snsCommands): Result {
            $snsCommands[] = [$command->getName(), $command->toArray()];

            return new Result([
                'TopicArn' => 'arn:aws:sns:us-east-1:123456789012:orders.fifo',
            ]);
        },
        function ($command) use (&$snsCommands): Result {
            $snsCommands[] = [$command->getName(), $command->toArray()];

            return new Result(['SubscriptionArn' => 'arn:aws:sns:first-subscription']);
        },
        function ($command) use (&$snsCommands): Result {
            $snsCommands[] = [$command->getName(), $command->toArray()];

            return new Result(['SubscriptionArn' => 'arn:aws:sns:second-subscription']);
        },
    );
    $sqsHandler = new MockHandler([
        sqsMissingQueueException(),
        sqsMissingQueueException(),
        sqsMissingQueueException(),
        sqsMissingQueueException(),
        function ($command) use (&$sqsCommands): Result {
            $sqsCommands[] = [$command->getName(), $command->toArray()];

            return new Result([
                'QueueUrl' => 'http://localhost:4566/123456789012/application-a--warehouse.fifo',
            ]);
        },
        function ($command) use (&$sqsCommands): Result {
            $sqsCommands[] = [$command->getName(), $command->toArray()];

            return new Result([
                'QueueUrl' => 'http://localhost:4566/123456789012/application-a--billing.fifo',
            ]);
        },
    ]);
    $stsHandler = new MockHandler([
        new Result(['Account' => '123456789012']),
    ]);
    $topology = snsSqsTopology($sns, $sqsHandler, $stsHandler);

    // --- Act ---
    $plan = $topology->planSync([
        snsSqsSubscription('warehouse'),
        snsSqsSubscription('billing'),
    ], 'application-a');
    $plan->apply();

    // --- Assert ---
    expect(array_column($snsCommands, 0))->toBe(['CreateTopic', 'Subscribe', 'Subscribe']);
    expect($snsCommands[0][1]['Name'])->toBe('orders.fifo');
    expect([
        $snsCommands[1][1]['Endpoint'],
        $snsCommands[2][1]['Endpoint'],
    ])->toBe([
        'arn:aws:sqs:us-east-1:123456789012:application-a--warehouse.fifo',
        'arn:aws:sqs:us-east-1:123456789012:application-a--billing.fifo',
    ]);
    expect(array_column($sqsCommands, 0))->toBe(['CreateQueue', 'CreateQueue']);
    expect([
        $sqsCommands[0][1]['QueueName'],
        $sqsCommands[1][1]['QueueName'],
    ])->toBe([
        'application-a--warehouse.fifo',
        'application-a--billing.fifo',
    ]);
});

test('adds a raw route to existing resources without replacing unrelated queue policy', function (): void {
    // --- Arrange ---
    $topicArn = 'arn:aws:sns:us-east-1:123456789012:orders.fifo';
    $queueArn = 'arn:aws:sqs:us-east-1:123456789012:application-a--warehouse.fifo';
    $queueUrl = 'http://localhost:4566/123456789012/application-a--warehouse.fifo';
    $existingStatement = [
        'Sid' => 'AllowMonitoring',
        'Effect' => 'Allow',
        'Principal' => ['AWS' => 'arn:aws:iam::123456789012:role/monitoring'],
        'Action' => 'sqs:GetQueueAttributes',
        'Resource' => $queueArn,
    ];
    $existingPolicy = json_encode([
        'Version' => '2012-10-17',
        'Statement' => [$existingStatement],
    ], JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES);
    $snsHandler = new MockHandler([
        new Result(['Attributes' => [
            'FifoTopic' => 'true',
            'FifoThroughputScope' => 'MessageGroup',
        ]]),
        new Result(['Subscriptions' => []]),
        new Result(['SubscriptionArn' => 'arn:aws:sns:subscription']),
    ]);
    $sqsHandler = new MockHandler([
        sqsMissingQueueException(),
        new Result(['QueueUrl' => $queueUrl]),
        new Result(['Attributes' => [
            'QueueArn' => $queueArn,
            'FifoQueue' => 'true',
            'DeduplicationScope' => 'messageGroup',
            'FifoThroughputLimit' => 'perMessageGroupId',
            'Policy' => $existingPolicy,
        ]]),
        new Result,
    ]);
    $topology = snsSqsTopology(
        new SnsClient(snsSqsTopologyClientOptions($snsHandler)),
        $sqsHandler,
        new MockHandler,
    );

    // --- Act ---
    $topology->planSync([snsSqsSubscription()], 'application-a')->apply();

    // --- Assert ---
    $setQueueAttributes = $sqsHandler->getLastCommand();
    $updatedPolicy = json_decode(
        $setQueueAttributes->get('Attributes')['Policy'],
        true,
        flags: JSON_THROW_ON_ERROR,
    );

    expect($setQueueAttributes->getName())->toBe('SetQueueAttributes');
    expect($setQueueAttributes->get('QueueUrl'))->toBe($queueUrl);
    expect($setQueueAttributes->get('Attributes')['VisibilityTimeout'])->toBe('30');
    expect($updatedPolicy['Statement'][0])->toBe($existingStatement);
    expect($updatedPolicy['Statement'][1])->toMatchArray([
        'Sid' => 'SpoolrailSnsPublish',
        'Action' => 'sqs:SendMessage',
        'Resource' => $queueArn,
        'Condition' => ['ArnEquals' => ['aws:SourceArn' => $topicArn]],
    ]);
    expect($snsHandler->getLastCommand()->toArray())->toMatchArray([
        'TopicArn' => $topicArn,
        'Protocol' => 'sqs',
        'Endpoint' => $queueArn,
        'Attributes' => ['RawMessageDelivery' => 'true'],
    ]);
});

test('treats a stale queue URL whose GetQueueAttributes reports a missing queue as absent and plans creation', function (): void {
    // --- Arrange ---
    $queueUrl = 'http://localhost:4566/123456789012/application-a--warehouse.fifo';
    $sqsCommands = [];
    $snsCommands = [];
    $snsHandler = new MockHandler([
        new Result(['Attributes' => [
            'FifoTopic' => 'true',
            'FifoThroughputScope' => 'MessageGroup',
        ]]),
        new Result(['Subscriptions' => []]),
        function ($command) use (&$snsCommands): Result {
            $snsCommands[] = [$command->getName(), $command->toArray()];

            return new Result(['SubscriptionArn' => 'arn:aws:sns:subscription']);
        },
    ]);
    $sqsHandler = new MockHandler([
        function ($command) use (&$sqsCommands): never {
            $sqsCommands[] = [$command->getName(), $command->toArray()];

            throw sqsMissingQueueException();
        },
        function ($command) use (&$sqsCommands, $queueUrl): Result {
            $sqsCommands[] = [$command->getName(), $command->toArray()];

            return new Result(['QueueUrl' => $queueUrl]);
        },
        function ($command) use (&$sqsCommands): never {
            $sqsCommands[] = [$command->getName(), $command->toArray()];

            throw sqsMissingQueueException('GetQueueAttributes');
        },
        function ($command) use (&$sqsCommands, $queueUrl): Result {
            $sqsCommands[] = [$command->getName(), $command->toArray()];

            return new Result(['QueueUrl' => $queueUrl]);
        },
    ]);
    $stsHandler = new MockHandler([
        new Result(['Account' => '123456789012']),
    ]);
    $topology = snsSqsTopology(
        new SnsClient(snsSqsTopologyClientOptions($snsHandler)),
        $sqsHandler,
        $stsHandler,
    );

    // --- Act ---
    $topology->planSync([snsSqsSubscription()], 'application-a')->apply();

    // --- Assert ---
    expect(array_column($sqsCommands, 0))->toBe([
        'GetQueueUrl',
        'GetQueueUrl',
        'GetQueueAttributes',
        'CreateQueue',
    ]);
    expect($sqsCommands[3][1]['QueueName'])->toBe('application-a--warehouse.fifo');
    expect($stsHandler->getLastCommand()->getName())->toBe('GetCallerIdentity');
    expect(array_column($snsCommands, 0))->toBe(['Subscribe']);
});

test('rejects an existing SNS route without raw message delivery', function (): void {
    // --- Arrange ---
    $topicArn = 'arn:aws:sns:us-east-1:123456789012:orders.fifo';
    $queueArn = 'arn:aws:sqs:us-east-1:123456789012:application-a--warehouse.fifo';
    $queueUrl = 'http://localhost:4566/123456789012/application-a--warehouse.fifo';
    $queuePolicy = json_encode([
        'Version' => '2012-10-17',
        'Statement' => [[
            'Sid' => 'SpoolrailSnsPublish',
            'Effect' => 'Allow',
            'Principal' => ['Service' => 'sns.amazonaws.com'],
            'Action' => 'sqs:SendMessage',
            'Resource' => $queueArn,
            'Condition' => ['ArnEquals' => ['aws:SourceArn' => $topicArn]],
        ]],
    ], JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES);
    $snsHandler = new MockHandler([
        new Result(['Attributes' => [
            'FifoTopic' => 'true',
            'FifoThroughputScope' => 'MessageGroup',
        ]]),
        new Result(['Subscriptions' => [[
            'SubscriptionArn' => 'arn:aws:sns:subscription',
            'Protocol' => 'sqs',
            'Endpoint' => $queueArn,
        ]]]),
        new Result(['Attributes' => ['RawMessageDelivery' => 'false']]),
    ]);
    $sqsHandler = new MockHandler([
        sqsMissingQueueException(),
        new Result(['QueueUrl' => $queueUrl]),
        new Result(['Attributes' => [
            'QueueArn' => $queueArn,
            'FifoQueue' => 'true',
            'DeduplicationScope' => 'messageGroup',
            'FifoThroughputLimit' => 'perMessageGroupId',
            'Policy' => $queuePolicy,
        ]]),
    ]);
    $topology = snsSqsTopology(
        new SnsClient(snsSqsTopologyClientOptions($snsHandler)),
        $sqsHandler,
        new MockHandler,
    );

    // --- Act ---
    $action = fn (): TopologyPlan => $topology->planSync([snsSqsSubscription()], 'application-a');

    // --- Assert ---
    expect($action)->toThrow(
        TopologyException::class,
        'must enable raw message delivery',
    );
    expect($snsHandler->getLastCommand()->getName())->toBe('GetSubscriptionAttributes');
    expect($sqsHandler->getLastCommand()->getName())->toBe('GetQueueAttributes');
});

test('rejects normal-throughput FIFO topics without mutating them', function (): void {
    // --- Arrange ---
    $snsHandler = new MockHandler([
        new Result(['Attributes' => [
            'FifoTopic' => 'true',
            'FifoThroughputScope' => 'Topic',
        ]]),
    ]);
    $sqsHandler = new MockHandler([
        sqsMissingQueueException(),
    ]);
    $topology = snsSqsTopology(
        new SnsClient(snsSqsTopologyClientOptions($snsHandler)),
        $sqsHandler,
        new MockHandler,
    );

    // --- Act ---
    $action = fn (): TopologyPlan => $topology->planSync([snsSqsSubscription()], 'application-a');

    // --- Assert ---
    expect($action)->toThrow(TopologyException::class, 'FifoThroughputScope');
    expect($snsHandler->getLastCommand()->getName())->toBe('GetTopicAttributes');
    expect($sqsHandler->getLastCommand()->getName())->toBe('GetQueueUrl');
});

test('rejects normal-throughput FIFO queues without mutating them', function (): void {
    // --- Arrange ---
    $queueUrl = 'http://localhost:4566/123456789012/application-a--warehouse.fifo';
    $snsHandler = new MockHandler([
        new Result(['Attributes' => [
            'FifoTopic' => 'true',
            'FifoThroughputScope' => 'MessageGroup',
        ]]),
        new Result(['Subscriptions' => []]),
    ]);
    $sqsHandler = new MockHandler([
        sqsMissingQueueException(),
        new Result(['QueueUrl' => $queueUrl]),
        new Result(['Attributes' => [
            'QueueArn' => 'arn:aws:sqs:us-east-1:123456789012:application-a--warehouse.fifo',
            'FifoQueue' => 'true',
            'DeduplicationScope' => 'queue',
            'FifoThroughputLimit' => 'perQueue',
        ]]),
    ]);
    $topology = snsSqsTopology(
        new SnsClient(snsSqsTopologyClientOptions($snsHandler)),
        $sqsHandler,
        new MockHandler,
    );

    // --- Act ---
    $action = fn (): TopologyPlan => $topology->planSync([snsSqsSubscription()], 'application-a');

    // --- Assert ---
    expect($action)->toThrow(TopologyException::class, 'DeduplicationScope');
    expect($snsHandler->getLastCommand()->getName())->toBe('ListSubscriptionsByTopic');
    expect($sqsHandler->getLastCommand()->getName())->toBe('GetQueueAttributes');
});

test('refuses to create resources with credentials from the wrong owning account', function (): void {
    // --- Arrange ---
    $snsHandler = new MockHandler;
    $sns = new SnsClient(snsSqsTopologyClientOptions($snsHandler));
    $snsHandler->append(new AwsException(
        'Topic not found.',
        $sns->getCommand('GetTopicAttributes'),
        ['response' => new Response(404), 'code' => 'NotFound'],
    ));
    $sqsHandler = new MockHandler([
        sqsMissingQueueException(),
        sqsMissingQueueException(),
    ]);
    $stsHandler = new MockHandler([
        new Result(['Account' => '999999999999']),
    ]);
    $topology = snsSqsTopology($sns, $sqsHandler, $stsHandler);

    // --- Act ---
    $action = fn (): TopologyPlan => $topology->planSync([snsSqsSubscription()], 'application-a');

    // --- Assert ---
    expect($action)->toThrow(
        TopologyException::class,
        'credentials for resource-owning account [123456789012]',
    );
    expect($snsHandler->getLastCommand()->getName())->toBe('GetTopicAttributes');
    expect($sqsHandler->getLastCommand()->getName())->toBe('GetQueueUrl');
    expect($stsHandler->getLastCommand()->getName())->toBe('GetCallerIdentity');
});

test('requests a topology retry when AWS discovery is rate limited', function (): void {
    // --- Arrange ---
    $commandClient = new SqsClient(snsSqsTopologyClientOptions(new MockHandler));
    $failure = new AwsException(
        'Rate exceeded.',
        $commandClient->getCommand('GetQueueUrl'),
        [
            'response' => new Response(400),
            'code' => 'ThrottlingException',
        ],
    );
    $sqsHandler = new MockHandler([$failure]);
    $topology = snsSqsTopology(
        new SnsClient(snsSqsTopologyClientOptions(new MockHandler)),
        $sqsHandler,
        new MockHandler,
    );

    // --- Act ---
    $caught = null;

    try {
        $topology->planSync([snsSqsSubscription()], 'application-a');
    } catch (TopologyException $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught)->toBeInstanceOf(TopologyException::class);
    expect($caught?->retryable)->toBeTrue();
    expect($caught?->getPrevious())->toBe($failure);
    expect(count($sqsHandler))->toBe(0);
});

test('requests a topology retry when AWS discovery loses its response', function (): void {
    // --- Arrange ---
    $commandClient = new SqsClient(snsSqsTopologyClientOptions(new MockHandler));
    $failure = new AwsException(
        'Connection reset.',
        $commandClient->getCommand('GetQueueUrl'),
    );
    $sqsHandler = new MockHandler([$failure]);
    $topology = snsSqsTopology(
        new SnsClient(snsSqsTopologyClientOptions(new MockHandler)),
        $sqsHandler,
        new MockHandler,
    );

    // --- Act ---
    $caught = null;

    try {
        $topology->planSync([snsSqsSubscription()], 'application-a');
    } catch (TopologyException $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught)->toBeInstanceOf(TopologyException::class);
    expect($caught?->retryable)->toBeTrue();
    expect($caught?->getPrevious())->toBe($failure);
    expect(count($sqsHandler))->toBe(0);
});

test('passes through ConfigurationException during AWS synchronization planning', function (): void {
    $sqsHandler = new MockHandler;
    $topology = snsSqsTopology(
        new SnsClient(snsSqsTopologyClientOptions(new MockHandler)),
        $sqsHandler,
        new MockHandler,
    );

    expect(fn (): TopologyPlan => $topology->planSync(
        [snsSqsSubscription('s'.str_repeat('u', 49))],
        'p'.str_repeat('r', 23),
    ))->toThrow(ConfigurationException::class, '80-byte transport limit');
    expect($sqsHandler->getLastCommand())->toBeNull();
});

test('treats a missing SQS queue as already deleted during subscription deletion', function (string $errorCode): void {
    $sqsClient = new SqsClient(snsSqsTopologyClientOptions(new MockHandler));
    $sqsHandler = new MockHandler([
        new AwsException(
            'The specified queue does not exist.',
            $sqsClient->getCommand('GetQueueUrl'),
            ['response' => new Response(400), 'code' => $errorCode],
        ),
    ]);
    $topology = snsSqsTopology(
        new SnsClient(snsSqsTopologyClientOptions(new MockHandler)),
        $sqsHandler,
        new MockHandler,
    );

    $topology->deleteSubscription('application-a--warehouse.fifo');

    expect(count($sqsHandler))->toBe(0);
})->with([
    'NonExistentQueue' => 'AWS.SimpleQueueService.NonExistentQueue',
    'QueueDoesNotExist' => 'QueueDoesNotExist',
]);

test('treats concurrent queue and SNS route removals as idempotent during subscription deletion while keeping missingQueueRoute explicit', function (): void {
    // --- Arrange ---
    $topicArn = 'arn:aws:sns:us-east-1:123456789012:orders.fifo';
    $queueArn = 'arn:aws:sqs:us-east-1:123456789012:application-a--warehouse.fifo';
    $queueUrl = 'http://localhost:4566/123456789012/application-a--warehouse.fifo';
    $policy = json_encode([
        'Version' => '2012-10-17',
        'Statement' => [[
            'Sid' => 'SpoolrailSnsPublish',
            'Effect' => 'Allow',
            'Principal' => ['Service' => 'sns.amazonaws.com'],
            'Action' => 'sqs:SendMessage',
            'Resource' => $queueArn,
            'Condition' => ['ArnEquals' => ['aws:SourceArn' => $topicArn]],
        ]],
    ], JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES);

    $snsHandler = new MockHandler;
    $sns = new SnsClient(snsSqsTopologyClientOptions($snsHandler));
    $snsHandler->append(
        new Result(['Subscriptions' => [[
            'SubscriptionArn' => 'arn:aws:sns:subscription',
            'Protocol' => 'sqs',
            'Endpoint' => $queueArn,
        ]]]),
        new AwsException(
            'Subscription not found.',
            $sns->getCommand('Unsubscribe'),
            ['response' => new Response(404), 'code' => 'NotFound'],
        ),
    );
    $sqsCommandClient = new SqsClient(snsSqsTopologyClientOptions(new MockHandler));
    $sqsHandler = new MockHandler([
        new Result(['QueueUrl' => $queueUrl]),
        new Result(['Attributes' => ['QueueArn' => $queueArn, 'Policy' => $policy]]),
        new AwsException(
            'Queue does not exist.',
            $sqsCommandClient->getCommand('DeleteQueue'),
            ['response' => new Response(400), 'code' => 'QueueDoesNotExist'],
        ),
    ]);
    $topology = snsSqsTopology($sns, $sqsHandler, new MockHandler);

    // --- Act & Assert ---
    $topology->deleteSubscription('application-a--warehouse.fifo');

    expect(count($snsHandler))->toBe(0);
    expect(count($sqsHandler))->toBe(0);

    $unroutedSqs = new MockHandler([
        new Result(['QueueUrl' => $queueUrl]),
        new Result(['Attributes' => ['QueueArn' => $queueArn]]),
    ]);
    $unroutedTopology = snsSqsTopology(
        new SnsClient(snsSqsTopologyClientOptions(new MockHandler)),
        $unroutedSqs,
        new MockHandler,
    );

    expect(fn () => $unroutedTopology->deleteSubscription('application-a--warehouse.fifo'))
        ->toThrow(TopologyException::class, 'has no Spoolrail SNS source in its policy');
});

test('reports only undeclared queues inside the ownership namespace', function (): void {
    // --- Arrange ---
    $listQueuesCommand = null;
    $sqsHandler = new MockHandler([
        function ($command) use (&$listQueuesCommand): Result {
            $listQueuesCommand = $command->toArray();

            return new Result([
                'QueueUrls' => [
                    'http://localhost:4566/123456789012/application-a-v2--orders.fifo',
                    'http://localhost:4566/123456789012/application-a--returns.fifo',
                    'http://localhost:4566/123456789012/application-a--orders.fifo',
                    'http://localhost:4566/123456789012/application-a--accounts.fifo',
                ],
            ]);
        },
    ]);
    $stsHandler = new MockHandler([
        new Result(['Account' => '123456789012']),
    ]);
    $topology = snsSqsTopology(
        new SnsClient(snsSqsTopologyClientOptions(new MockHandler)),
        $sqsHandler,
        $stsHandler,
    );

    // --- Act ---
    $queueNames = $topology->undeclaredSubscriptionResourceNames(
        [snsSqsSubscription('orders')],
        'application-a',
    );

    // --- Assert ---
    expect($stsHandler->getLastCommand()->getName())->toBe('GetCallerIdentity');
    expect($listQueuesCommand['QueueNamePrefix'] ?? null)->toBe('application-a--');
    expect($queueNames)->toBe([
        'application-a--accounts.fifo',
        'application-a--returns.fifo',
    ]);
});

test('refuses to list undeclared queues with credentials from the wrong owning account', function (): void {
    // --- Arrange ---
    $sqsHandler = new MockHandler;
    $stsHandler = new MockHandler([
        new Result(['Account' => '999999999999']),
    ]);
    $topology = snsSqsTopology(
        new SnsClient(snsSqsTopologyClientOptions(new MockHandler)),
        $sqsHandler,
        $stsHandler,
    );

    // --- Act ---
    $action = fn (): array => $topology->undeclaredSubscriptionResourceNames(
        [snsSqsSubscription('orders')],
        'application-a',
    );

    // --- Assert ---
    expect($action)->toThrow(
        TopologyException::class,
        'credentials for resource-owning account [123456789012]',
    );
    expect($stsHandler->getLastCommand()->getName())->toBe('GetCallerIdentity');
    expect($sqsHandler->getLastCommand())->toBeNull();
});

test('masks 404 only on the final SNS deleteTopic call', function (): void {
    $snsHandler = new MockHandler;
    $sns = new SnsClient(snsSqsTopologyClientOptions($snsHandler));
    $snsHandler->append(
        new Result(['Attributes' => [
            'FifoTopic' => 'true',
            'FifoThroughputScope' => 'MessageGroup',
        ]]),
        new Result(['Subscriptions' => []]),
        new AwsException(
            'Topic already deleted.',
            $sns->getCommand('DeleteTopic'),
            ['response' => new Response(404), 'code' => 'NotFound'],
        ),
    );
    $topology = snsSqsTopology($sns, new MockHandler, new MockHandler);

    $topology->deleteTopic('orders');

    expect(count($snsHandler))->toBe(0);
});

/**
 * @return array<string, mixed>
 */
function snsSqsTopologyClientOptions(MockHandler $handler): array
{
    return [
        'version' => 'latest',
        'region' => 'us-east-1',
        'endpoint' => 'http://localhost:4566',
        'credentials' => false,
        'handler' => $handler,
        'retries' => 0,
    ];
}

function snsSqsTopology(
    SnsClient $sns,
    MockHandler $sqsHandler,
    MockHandler $stsHandler,
): Topology {
    $config = new ConnectionConfig('snssqs', [
        'region' => 'us-east-1',
        'account_id' => '123456789012',
        'fifo' => true,
    ]);

    return new Topology(
        $config,
        $sns,
        new SqsClient(snsSqsTopologyClientOptions($sqsHandler)),
        new StsClient(snsSqsTopologyClientOptions($stsHandler)),
        new QueuePolicy,
    );
}

function snsSqsSubscription(string $name = 'warehouse'): Subscription
{
    return new Subscription(
        'orders',
        $name,
        RecordingMessageHandler::class,
        static function (): void {},
    );
}

function sqsMissingQueueException(
    string $command = 'GetQueueUrl',
    string $errorCode = 'AWS.SimpleQueueService.NonExistentQueue',
): AwsException {
    $client = new SqsClient(snsSqsTopologyClientOptions(new MockHandler));

    return new AwsException(
        'The specified queue does not exist.',
        $client->getCommand($command),
        ['response' => new Response(400), 'code' => $errorCode],
    );
}
