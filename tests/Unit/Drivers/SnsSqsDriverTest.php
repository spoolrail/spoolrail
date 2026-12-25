<?php

declare(strict_types=1);

use Aws\CommandInterface;
use Aws\Exception\AwsException;
use Aws\Exception\CredentialsException;
use Aws\Handler\Guzzle\GuzzleHandler;
use Aws\MockHandler;
use Aws\Result;
use Aws\Sns\SnsClient;
use Aws\Sqs\Exception\SqsException;
use Aws\Sqs\SqsClient;
use GuzzleHttp\Client;
use GuzzleHttp\Handler\CurlMultiHandler;
use GuzzleHttp\HandlerStack;
use GuzzleHttp\Psr7\Response;
use Ramsey\Uuid\Uuid;
use Spoolrail\Spoolrail\Contracts\CanManageTopology;
use Spoolrail\Spoolrail\Drivers\SnsSqsDriver;
use Spoolrail\Spoolrail\Enums\PublicationOutcome;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\PublicationException;
use Spoolrail\Spoolrail\SnsSqs\ConnectionConfig;
use Spoolrail\Spoolrail\SnsSqs\Receipt;
use Spoolrail\Spoolrail\Topology\OwnershipPrefix;

test('publishes FIFO messages in the default topic lane with logical deduplication identity', function (): void {
    // --- Arrange ---
    $snsHandler = new MockHandler([new Result(['MessageId' => 'transport-id'])]);
    $driver = snsSqsDriver($snsHandler);
    $body = snsSqsMessageBody();

    // --- Act ---
    $driver->publish('orders', $body, ['correlation-id' => 'A-42']);

    // --- Assert ---
    $request = array_filter(
        $snsHandler->getLastCommand()->toArray(),
        static fn (string $key): bool => ! str_starts_with($key, '@'),
        ARRAY_FILTER_USE_KEY,
    );

    expect($request)->toBe([
        'TopicArn' => 'arn:aws:sns:us-east-1:123456789012:orders.fifo',
        'Message' => $body,
        'MessageAttributes' => [
            'correlation-id' => [
                'DataType' => 'String',
                'StringValue' => 'A-42',
            ],
        ],
        'MessageGroupId' => 'spoolrail',
        'MessageDeduplicationId' => '01890a5d-ac96-774b-bcd0-48f622f3e798',
    ]);
});

test('uses a custom ordering key as the FIFO message group', function (): void {
    // --- Arrange ---
    $handler = new MockHandler([new Result]);
    $driver = snsSqsDriver($handler);

    // --- Act ---
    $driver->publish('orders', snsSqsMessageBody(), [], 'order:42');

    // --- Assert ---
    expect($handler->getLastCommand()->toArray())->toMatchArray([
        'MessageGroupId' => 'order:42',
        'MessageDeduplicationId' => '01890a5d-ac96-774b-bcd0-48f622f3e798',
    ]);
});

test('forwards a standard fair-queue group only when one is supplied', function (): void {
    // --- Arrange ---
    $handler = new MockHandler([new Result, new Result]);
    $driver = snsSqsDriver($handler, fifo: false);

    // --- Act ---
    $driver->publish('orders', snsSqsMessageBody(), [], 'tenant:42');
    $withKey = $handler->getLastCommand()->toArray();
    $driver->publish('orders', snsSqsMessageBody(), []);
    $withoutKey = $handler->getLastCommand()->toArray();

    // --- Assert ---
    expect($withKey['MessageGroupId'])->toBe('tenant:42');
    expect($withKey)->not->toHaveKey('MessageDeduplicationId');
    expect($withoutKey)->not->toHaveKeys(['MessageGroupId', 'MessageDeduplicationId']);
});

test('limits SNS publications to the publish timeout and leaves SQS receives on the request timeout', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.prefix', 'warehouse');
    $config = new ConnectionConfig('snssqs', [
        'region' => 'us-east-1',
        'account_id' => '123456789012',
        'connection_timeout' => 4,
        'request_timeout' => 40,
        'publish_timeout' => 15,
    ]);
    $snsHandler = new MockHandler([new Result]);
    $sqsHandler = new MockHandler([
        new Result(['QueueUrl' => 'https://sqs.us-east-1.amazonaws.com/123456789012/warehouse--orders.fifo']),
        new Result,
    ]);
    $driver = new SnsSqsDriver(
        $config,
        new SnsClient([...$config->singleAttemptClientOptions(), ...snsSqsClientOptions($snsHandler)]),
        new SqsClient([...$config->singleAttemptClientOptions(), ...snsSqsClientOptions($sqsHandler)]),
        Mockery::mock(CanManageTopology::class),
        app(OwnershipPrefix::class),
        new CurlMultiHandler(['select_timeout' => 0.001]),
        1,
    );

    // --- Act ---
    $driver->publish('orders', snsSqsMessageBody(), []);
    $driver->receive('orders', static function (): void {}, static fn (Throwable $exception): never => throw $exception);
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($snsHandler->getLastCommand()['@http'])->toMatchArray(['connect_timeout' => 4, 'timeout' => 15]);
    expect($sqsHandler->getLastCommand()->getName())->toBe('ReceiveMessage');
    expect($sqsHandler->getLastCommand()['@http'])->toMatchArray(['connect_timeout' => 4, 'timeout' => 40]);
});

test('reports a credential resolution failure as not sent', function (): void {
    // --- Arrange ---
    $failure = new CredentialsException('No AWS credentials are available.');
    $handler = new MockHandler([$failure]);
    $driver = snsSqsDriver($handler);

    // --- Act ---
    $caught = null;

    try {
        $driver->publish('orders', snsSqsMessageBody(), []);
    } catch (PublicationException $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught?->outcome)->toBe(PublicationOutcome::NotSent);
    expect($caught?->getPrevious())->toBe($failure);
    expect(count($handler))->toBe(0);
});

test('reports an explicit SNS refusal as rejected after one attempt', function (): void {
    // --- Arrange ---
    $client = new SnsClient(snsSqsClientOptions());
    $failure = new AwsException(
        'Forbidden',
        $client->getCommand('Publish'),
        ['response' => new Response(403)],
    );
    $handler = new MockHandler([$failure]);
    $driver = snsSqsDriver($handler);

    // --- Act ---
    $caught = null;

    try {
        $driver->publish('orders', snsSqsMessageBody(), []);
    } catch (PublicationException $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught?->outcome)->toBe(PublicationOutcome::Rejected);
    expect($caught?->getPrevious())->toBe($failure);
    expect(count($handler))->toBe(0);
});

test('reports SNS throttling as a retryable failure', function (): void {
    // --- Arrange ---
    $client = new SnsClient(snsSqsClientOptions());
    $failure = new AwsException(
        'Rate exceeded.',
        $client->getCommand('Publish'),
        [
            'response' => new Response(400),
            'code' => 'ThrottlingException',
        ],
    );
    $handler = new MockHandler([$failure]);
    $driver = snsSqsDriver($handler);

    // --- Act ---
    $caught = null;

    try {
        $driver->publish('orders', snsSqsMessageBody(), []);
    } catch (PublicationException $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught?->outcome)->toBe(PublicationOutcome::NotSent);
    expect($caught?->getPrevious())->toBe($failure);
});

test('reports an uncertain transport failure without a hidden retry', function (): void {
    // --- Arrange ---
    $client = new SnsClient(snsSqsClientOptions());
    $failure = new AwsException(
        'Service unavailable after dispatch.',
        $client->getCommand('Publish'),
        ['response' => new Response(503)],
    );
    $handler = new MockHandler([$failure]);
    $driver = snsSqsDriver($handler);

    // --- Act ---
    $caught = null;

    try {
        $driver->publish('orders', snsSqsMessageBody(), []);
    } catch (PublicationException $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught?->outcome)->toBe(PublicationOutcome::Unknown);
    expect($caught?->getPrevious())->toBe($failure);
    expect(count($handler))->toBe(0);
});

test('passes through ConfigurationException for over-limit topics without wrapping in PublicationException', function (): void {
    $handler = new MockHandler;
    $driver = snsSqsDriver($handler);

    expect(fn () => $driver->publish('t'.str_repeat('o', 251), snsSqsMessageBody(), []))
        ->toThrow(ConfigurationException::class, '256-byte transport limit');
});

test('throws ConfigurationException from receive when the ownership prefix is missing or invalid', function (?string $prefix, string $expectedError): void {
    // --- Arrange ---
    $sqsHandler = new MockHandler;
    $driver = snsSqsDriver(new MockHandler, $sqsHandler);
    config()->set('spoolrail.prefix', $prefix);
    $failed = false;

    // --- Act / Assert ---
    expect(fn () => $driver->receive(
        'warehouse-orders',
        static function (): void {},
        function () use (&$failed): void {
            $failed = true;
        },
    ))->toThrow(ConfigurationException::class, $expectedError);

    expect($failed)->toBeFalse();
})->with([
    'missing' => [
        null,
        'Spoolrail ownership prefix is required for receive-side operations.',
    ],
    'invalid' => [
        'billing--v2',
        'Spoolrail ownership prefix must contain at most 23 ASCII characters',
    ],
]);

test('receives a native SQS batch through a long poll and settles each delivery independently', function (): void {
    // --- Arrange ---
    $queueUrl = 'http://localhost:4566/123456789012/warehouse-orders.fifo';
    $sqsHandler = new MockHandler([
        new Result(['QueueUrl' => $queueUrl]),
        new Result(['Messages' => [
            sqsDelivery(),
            sqsDelivery('B-43', 'receipt-handle-2', 'sqs-message-id-2'),
        ]]),
        new Result,
        new Result,
    ]);
    $driver = snsSqsDriver(new MockHandler, $sqsHandler, receiveBatchSize: 2);
    $deliveries = [];

    // --- Act ---
    $driver->receive('warehouse-orders', function (array $received) use (&$deliveries): void {
        $deliveries = $received;
    }, static function (): void {});
    $driver->waitForConsumerIo();
    $waitTimeSeconds = $sqsHandler->getLastCommand()->get('WaitTimeSeconds');

    $acknowledged = 0;
    foreach ($deliveries as $delivery) {
        $driver->acknowledge(
            $delivery->receipt,
            function () use (&$acknowledged): void {
                $acknowledged++;
            },
            static function (): void {},
        );
    }
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($deliveries)->toHaveCount(2);
    expect($waitTimeSeconds)->toBe(20);
    expect($deliveries[0]->body)->toBe(snsSqsMessageBody());
    expect($deliveries[0]->headers)->toBe(['correlation-id' => 'A-42']);
    expect($deliveries[0]->transportMessageId)->toBe('sqs-message-id');
    expect($deliveries[0]->transportPublishedAt?->getTimestampMs())->toBe(1_784_112_188_417);
    expect($deliveries[0]->redelivered)->toBeTrue();
    expect($deliveries[0]->orderingKey)->toBe('order:42');
    expect($acknowledged)->toBe(2);
    expect($sqsHandler->getLastCommand()->getName())->toBe('DeleteMessage');
    expect($sqsHandler->getLastCommand()->get('ReceiptHandle'))->toBe('receipt-handle-2');
});

test('keeps a sibling SQS receive usable after one subscription returns an invalid delivery', function (): void {
    // --- Arrange ---
    $warehouseQueueUrl = 'http://localhost:4566/123456789012/warehouse-orders.fifo';
    $billingQueueUrl = 'http://localhost:4566/123456789012/billing-orders.fifo';
    $sqsHandler = new MockHandler([
        new Result(['QueueUrl' => $warehouseQueueUrl]),
        new Result(['QueueUrl' => $billingQueueUrl]),
        new Result(['Messages' => [['Body' => '', 'ReceiptHandle' => 'invalid']]]),
        new Result(['Messages' => [sqsDelivery('B-43')]]),
    ]);
    $driver = snsSqsDriver(new MockHandler, $sqsHandler);
    $warehouseFailure = null;
    $billingDeliveries = [];

    // --- Act ---
    $driver->receive(
        'warehouse-orders',
        static function (): void {},
        function (Throwable $exception) use (&$warehouseFailure): void {
            $warehouseFailure = $exception;
        },
    );
    $driver->receive(
        'billing-orders',
        function (array $deliveries) use (&$billingDeliveries): void {
            $billingDeliveries = $deliveries;
        },
        static function (): void {},
    );

    for ($tick = 0; $tick < 5 && (! $warehouseFailure instanceof Throwable || $billingDeliveries === []); $tick++) {
        $driver->waitForConsumerIo();
    }

    // --- Assert ---
    expect($warehouseFailure)->toBeInstanceOf(UnexpectedValueException::class);
    expect($billingDeliveries)->toHaveCount(1);
    expect($billingDeliveries[0]->body)->toBe(snsSqsMessageBody('B-43'));
});

test('resolves SQS queue URLs asynchronously without blocking sibling receives', function (): void {
    // --- Arrange ---
    [$server, $address] = snsSqsLoopbackServer();
    $driver = snsSqsLoopbackDriver($address);
    $slowQueueUrl = "http://$address/123456789012/warehouse--slow-orders.fifo";
    $fastQueueUrl = "http://$address/123456789012/warehouse--fast-orders.fifo";
    $slowDeliveries = [];
    $slowFailure = null;
    $fastDeliveries = [];
    $fastSecondDeliveries = [];
    $fastFailure = null;
    $getQueueUrlCounts = [];
    /** @var array<int, array{socket: resource, buffer: string}> $connections */
    $connections = [];
    /** @var resource|null $heldSlowSocket */
    $heldSlowSocket = null;
    $slowHeldBeforeFast = false;
    $slowSettledBeforeFast = null;

    try {
        // --- Act ---
        $driver->receive(
            'slow-orders',
            function (array $deliveries) use (&$slowDeliveries): void {
                $slowDeliveries = $deliveries;
            },
            function (Throwable $exception) use (&$slowFailure): void {
                $slowFailure = $exception;
            },
        );

        $holdDeadline = microtime(true) + 2.0;

        while (! is_resource($heldSlowSocket) && ! $slowFailure instanceof Throwable && microtime(true) < $holdDeadline) {
            $driver->waitForConsumerIo();

            foreach (snsSqsAcceptCompleteRequests($server, $connections) as $request) {
                $payload = json_decode($request['body'], true, flags: JSON_THROW_ON_ERROR);

                if ($request['target'] === 'AmazonSQS.GetQueueUrl') {
                    $queueName = (string) ($payload['QueueName'] ?? '');
                    $getQueueUrlCounts[$queueName] = ($getQueueUrlCounts[$queueName] ?? 0) + 1;
                    $heldSlowSocket = $request['socket'];
                }
            }
        }

        $slowHeldBeforeFast = is_resource($heldSlowSocket);

        $driver->receive(
            'fast-orders',
            function (array $deliveries) use (&$fastDeliveries): void {
                $fastDeliveries = $deliveries;
            },
            function (Throwable $exception) use (&$fastFailure): void {
                $fastFailure = $exception;
            },
        );

        $fastDeadline = microtime(true) + 2.0;

        while ($fastDeliveries === [] && ! $fastFailure instanceof Throwable && ! $slowFailure instanceof Throwable && microtime(true) < $fastDeadline) {
            $driver->waitForConsumerIo();

            foreach (snsSqsAcceptCompleteRequests($server, $connections) as $request) {
                $payload = json_decode($request['body'], true, flags: JSON_THROW_ON_ERROR);

                if ($request['target'] === 'AmazonSQS.GetQueueUrl') {
                    $queueName = (string) ($payload['QueueName'] ?? '');
                    $getQueueUrlCounts[$queueName] = ($getQueueUrlCounts[$queueName] ?? 0) + 1;
                    snsSqsRespondJson($request['socket'], ['QueueUrl' => $fastQueueUrl]);

                    continue;
                }

                if ($request['target'] === 'AmazonSQS.ReceiveMessage') {
                    snsSqsRespondJson($request['socket'], ['Messages' => [sqsDelivery('FAST-1', 'fast-handle')]]);
                }
            }
        }

        $slowSettledBeforeFast = $slowDeliveries !== [] || $slowFailure instanceof Throwable;

        if (is_resource($heldSlowSocket)) {
            snsSqsRespondJson($heldSlowSocket, ['QueueUrl' => $slowQueueUrl]);
            $heldSlowSocket = null;
        }

        $slowDeadline = microtime(true) + 2.0;

        while ($slowDeliveries === [] && ! $slowFailure instanceof Throwable && microtime(true) < $slowDeadline) {
            $driver->waitForConsumerIo();

            foreach (snsSqsAcceptCompleteRequests($server, $connections) as $request) {
                if ($request['target'] === 'AmazonSQS.ReceiveMessage') {
                    snsSqsRespondJson($request['socket'], ['Messages' => [sqsDelivery('SLOW-1', 'slow-handle')]]);
                }
            }
        }

        $driver->receive(
            'fast-orders',
            function (array $deliveries) use (&$fastSecondDeliveries): void {
                $fastSecondDeliveries = $deliveries;
            },
            function (Throwable $exception) use (&$fastFailure): void {
                $fastFailure = $exception;
            },
        );

        $secondDeadline = microtime(true) + 2.0;

        while ($fastSecondDeliveries === [] && ! $fastFailure instanceof Throwable && microtime(true) < $secondDeadline) {
            $driver->waitForConsumerIo();

            foreach (snsSqsAcceptCompleteRequests($server, $connections) as $request) {
                $payload = json_decode($request['body'], true, flags: JSON_THROW_ON_ERROR);

                if ($request['target'] === 'AmazonSQS.GetQueueUrl') {
                    $queueName = (string) ($payload['QueueName'] ?? '');
                    $getQueueUrlCounts[$queueName] = ($getQueueUrlCounts[$queueName] ?? 0) + 1;
                    snsSqsRespondJson($request['socket'], ['QueueUrl' => $fastQueueUrl]);

                    continue;
                }

                if ($request['target'] === 'AmazonSQS.ReceiveMessage') {
                    snsSqsRespondJson($request['socket'], ['Messages' => [sqsDelivery('FAST-2', 'fast-handle-2')]]);
                }
            }
        }
    } finally {
        $driver->close();

        if (is_resource($heldSlowSocket)) {
            fclose($heldSlowSocket);
        }

        foreach ($connections as $entry) {
            fclose($entry['socket']);
        }

        fclose($server);
    }

    // --- Assert ---
    expect($fastFailure)->toBeNull();
    expect($slowFailure)->toBeNull();
    expect($slowHeldBeforeFast)->toBeTrue();
    expect($slowSettledBeforeFast)->toBeFalse();
    expect($fastDeliveries)->toHaveCount(1);
    expect($fastDeliveries[0]->body)->toBe(snsSqsMessageBody('FAST-1'));
    expect($slowDeliveries)->toHaveCount(1);
    expect($slowDeliveries[0]->body)->toBe(snsSqsMessageBody('SLOW-1'));
    expect($fastSecondDeliveries)->toHaveCount(1);
    expect($fastSecondDeliveries[0]->body)->toBe(snsSqsMessageBody('FAST-2'));
    expect($getQueueUrlCounts)->toBe([
        'warehouse--slow-orders.fifo' => 1,
        'warehouse--fast-orders.fifo' => 1,
    ]);
});

test('releases SQS messages that an open receive returns while the driver closes', function (): void {
    // --- Arrange ---
    $sqsHandler = new MockHandler([
        new Result(['QueueUrl' => 'http://localhost:4566/123456789012/warehouse--warehouse-orders.fifo']),
        new Result(['Messages' => []]),
        new Result(['Messages' => [sqsDelivery('A-42', 'late-handle')]]),
        new Result,
    ]);
    $driver = snsSqsDriver(new MockHandler, $sqsHandler);
    $receivedCalls = 0;
    $driver->receive('warehouse-orders', static function (): void {}, static function (): void {});
    $driver->waitForConsumerIo();
    $driver->receive('warehouse-orders', function () use (&$receivedCalls): void {
        $receivedCalls++;
    }, static function (): void {});

    // --- Act ---
    $driver->close();

    // --- Assert ---
    $release = $sqsHandler->getLastCommand();
    expect($receivedCalls)->toBe(0);
    expect($release->getName())->toBe('ChangeMessageVisibilityBatch');
    expect($release->get('Entries'))->toBe([
        ['Id' => '0', 'ReceiptHandle' => 'late-handle', 'VisibilityTimeout' => 0],
    ]);
});

test('does not start a receive or invoke callbacks when a queue URL lookup settles while the driver closes', function (): void {
    // --- Arrange ---
    $commands = [];
    $sqsHandler = new MockHandler([
        static function (CommandInterface $command) use (&$commands): Result {
            $commands[] = $command->getName();

            return new Result(['QueueUrl' => 'http://localhost:4566/123456789012/warehouse--warehouse-orders.fifo']);
        },
        static function (CommandInterface $command) use (&$commands): Result {
            $commands[] = $command->getName();

            return new Result(['Messages' => []]);
        },
    ]);
    $driver = snsSqsDriver(new MockHandler, $sqsHandler);
    $receivedCalls = 0;
    $failure = null;
    $driver->receive(
        'warehouse-orders',
        function () use (&$receivedCalls): void {
            $receivedCalls++;
        },
        function (Throwable $exception) use (&$failure): void {
            $failure = $exception;
        },
    );

    // --- Act ---
    $driver->close();

    // --- Assert ---
    expect($commands)->toBe(['GetQueueUrl']);
    expect($receivedCalls)->toBe(0);
    expect($failure)->toBeNull();
});

test('cancels an in-flight SQS queue URL lookup on close without invoking callbacks or starting a receive', function (): void {
    // --- Arrange ---
    [$server, $address] = snsSqsLoopbackServer();
    $driver = snsSqsLoopbackDriver($address);
    $queueUrl = "http://$address/123456789012/warehouse--warehouse-orders.fifo";
    $receivedCalls = 0;
    $failure = null;
    $targets = [];
    /** @var array<int, array{socket: resource, buffer: string}> $connections */
    $connections = [];
    /** @var resource|null $heldSocket */
    $heldSocket = null;

    try {
        // --- Act ---
        $driver->receive(
            'warehouse-orders',
            function () use (&$receivedCalls): void {
                $receivedCalls++;
            },
            function (Throwable $exception) use (&$failure): void {
                $failure = $exception;
            },
        );

        $deadline = microtime(true) + 2.0;

        while (! is_resource($heldSocket) && $receivedCalls === 0 && ! $failure instanceof Throwable && microtime(true) < $deadline) {
            $driver->waitForConsumerIo();

            foreach (snsSqsAcceptCompleteRequests($server, $connections) as $request) {
                $targets[] = $request['target'];
                $heldSocket = $request['socket'];
            }
        }

        $driver->close();

        if (is_resource($heldSocket)) {
            snsSqsRespondJson($heldSocket, ['QueueUrl' => $queueUrl]);
            $heldSocket = null;
        }

        for ($tick = 0; $tick < 5; $tick++) {
            $driver->waitForConsumerIo();

            foreach (snsSqsAcceptCompleteRequests($server, $connections) as $request) {
                $targets[] = $request['target'];
                fclose($request['socket']);
            }
        }
    } finally {
        $driver->close();

        if (is_resource($heldSocket)) {
            fclose($heldSocket);
        }

        foreach ($connections as $entry) {
            fclose($entry['socket']);
        }

        fclose($server);
    }

    // --- Assert ---
    expect($targets)->toBe(['AmazonSQS.GetQueueUrl']);
    expect($receivedCalls)->toBe(0);
    expect($failure)->toBeNull();
});

test('reports missing or failed SQS queue URL lookups without caching them', function (): void {
    // --- Arrange ---
    $queueUrl = 'http://localhost:4566/123456789012/warehouse-orders.fifo';
    $client = new SqsClient(snsSqsClientOptions());
    $sqsFailure = new SqsException(
        'The specified queue does not exist.',
        $client->getCommand('GetQueueUrl'),
        [
            'response' => new Response(400),
            'code' => 'AWS.SimpleQueueService.NonExistentQueue',
        ],
    );
    $sqsHandler = new MockHandler([
        new Result(['QueueUrl' => '']),
        $sqsFailure,
        new Result(['QueueUrl' => $queueUrl]),
        new Result(['Messages' => [sqsDelivery('A-42')]]),
    ]);
    $driver = snsSqsDriver(new MockHandler, $sqsHandler);
    $failures = [];
    $deliveries = [];

    // --- Act ---
    $driver->receive(
        'warehouse-orders',
        static function (): void {},
        function (Throwable $exception) use (&$failures): void {
            $failures[] = $exception;
        },
    );
    $driver->waitForConsumerIo();

    $driver->receive(
        'warehouse-orders',
        static function (): void {},
        function (Throwable $exception) use (&$failures): void {
            $failures[] = $exception;
        },
    );
    $driver->waitForConsumerIo();

    $driver->receive(
        'warehouse-orders',
        function (array $received) use (&$deliveries): void {
            $deliveries = $received;
        },
        function (Throwable $exception) use (&$failures): void {
            $failures[] = $exception;
        },
    );
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($failures)->toHaveCount(2);
    expect($failures[0])->toBeInstanceOf(UnexpectedValueException::class);
    expect($failures[0]->getMessage())->toBe('SQS GetQueueUrl returned no queue URL.');
    expect($failures[1])->toBe($sqsFailure);
    expect($deliveries)->toHaveCount(1);
    expect($deliveries[0]->body)->toBe(snsSqsMessageBody('A-42'));
    expect(count($sqsHandler))->toBe(0);
});

test('uses a fresh FIFO receive identity for each logical receive attempt', function (): void {
    // --- Arrange ---
    $queueUrl = 'http://localhost:4566/123456789012/warehouse-orders.fifo';
    $receiveRequestAttemptIds = [];
    $sqsHandler = new MockHandler([
        new Result(['QueueUrl' => $queueUrl]),
        function ($command) use (&$receiveRequestAttemptIds): Result {
            $receiveRequestAttemptIds[] = $command->get('ReceiveRequestAttemptId');

            return new Result(['Messages' => []]);
        },
        function ($command) use (&$receiveRequestAttemptIds): Result {
            $receiveRequestAttemptIds[] = $command->get('ReceiveRequestAttemptId');

            return new Result(['Messages' => []]);
        },
    ]);
    $driver = snsSqsDriver(new MockHandler, $sqsHandler);

    // --- Act ---
    $driver->receive('warehouse-orders', static function (): void {}, static function (): void {});
    $driver->waitForConsumerIo();
    $driver->receive('warehouse-orders', static function (): void {}, static function (): void {});
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($receiveRequestAttemptIds)->toHaveCount(2);
    expect(Uuid::isValid($receiveRequestAttemptIds[0]))->toBeTrue();
    expect(Uuid::isValid($receiveRequestAttemptIds[1]))->toBeTrue();
    expect($receiveRequestAttemptIds[1])->not->toBe($receiveRequestAttemptIds[0]);
});

test('keeps one FIFO receive identity across retries of a logical attempt', function (): void {
    // --- Arrange ---
    $queueUrl = 'http://localhost:4566/123456789012/warehouse-orders.fifo';
    $receiveRequestAttemptIds = [];
    $sqsHandler = new MockHandler([
        new Result(['QueueUrl' => $queueUrl]),
        function (CommandInterface $command) use (&$receiveRequestAttemptIds): AwsException {
            $receiveRequestAttemptIds[] = $command->get('ReceiveRequestAttemptId');

            return new AwsException(
                'SQS is temporarily unavailable.',
                $command,
                [
                    'response' => new Response(503),
                    'code' => 'ServiceUnavailable',
                ],
            );
        },
        function (CommandInterface $command) use (&$receiveRequestAttemptIds): Result {
            $receiveRequestAttemptIds[] = $command->get('ReceiveRequestAttemptId');

            return new Result(['Messages' => []]);
        },
    ]);
    $driver = snsSqsDriver(
        new MockHandler,
        $sqsHandler,
        sqsRetries: 1,
    );
    $received = false;
    $failure = null;

    // --- Act ---
    $driver->receive(
        'warehouse-orders',
        function () use (&$received): void {
            $received = true;
        },
        function (Throwable $exception) use (&$failure): void {
            $failure = $exception;
        },
    );

    for ($tick = 0; $tick < 20 && ! $received && ! $failure instanceof Throwable; $tick++) {
        $driver->waitForConsumerIo();
    }

    // --- Assert ---
    expect($failure)->toBeNull();
    expect($received)->toBeTrue();
    expect($receiveRequestAttemptIds)->toHaveCount(2);
    expect($receiveRequestAttemptIds[0])->toBeString();
    expect($receiveRequestAttemptIds[1])->toBe($receiveRequestAttemptIds[0]);
});

test('releases an SQS delivery by making it immediately visible', function (): void {
    // --- Arrange ---
    $queueUrl = 'http://localhost:4566/123456789012/warehouse-orders.fifo';
    $sqsHandler = new MockHandler([
        new Result(['QueueUrl' => $queueUrl]),
        new Result(['Messages' => [sqsDelivery()]]),
        new Result,
    ]);
    $driver = snsSqsDriver(new MockHandler, $sqsHandler);
    $delivery = null;
    $driver->receive('warehouse-orders', function (array $deliveries) use (&$delivery): void {
        $delivery = $deliveries[0];
    }, static function (): void {});
    $driver->waitForConsumerIo();

    // --- Act ---
    $released = false;
    $driver->release(
        $delivery->receipt,
        function () use (&$released): void {
            $released = true;
        },
        static function (): void {},
    );
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($released)->toBeTrue();
    expect($sqsHandler->getLastCommand()->getName())->toBe('ChangeMessageVisibility');
    expect($sqsHandler->getLastCommand()->get('ReceiptHandle'))->toBe('receipt-handle');
    expect($sqsHandler->getLastCommand()->get('VisibilityTimeout'))->toBe(0);
});

test('reports independent SQS settlement failures through their delivery callbacks', function (): void {
    // --- Arrange ---
    $client = new SqsClient(snsSqsClientOptions());
    $acknowledgmentFailure = new AwsException(
        'DeleteMessage failed.',
        $client->getCommand('DeleteMessage'),
        ['response' => new Response(503)],
    );
    $releaseFailure = new AwsException(
        'ChangeMessageVisibility failed.',
        $client->getCommand('ChangeMessageVisibility'),
        ['response' => new Response(503)],
    );
    $driver = snsSqsDriver(
        new MockHandler,
        new MockHandler([$acknowledgmentFailure, $releaseFailure]),
    );
    $receipt = new Receipt('https://sqs.example/warehouse-orders', 'receipt-handle');
    $completed = 0;
    $failures = [];

    // --- Act ---
    $driver->acknowledge(
        $receipt,
        function () use (&$completed): void {
            $completed++;
        },
        function (Throwable $exception) use (&$failures): void {
            $failures[] = $exception;
        },
    );
    $driver->release(
        $receipt,
        function () use (&$completed): void {
            $completed++;
        },
        function (Throwable $exception) use (&$failures): void {
            $failures[] = $exception;
        },
    );
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($completed)->toBe(0);
    expect($failures)->toHaveCount(2);
    expect($failures[0])->toBe($acknowledgmentFailure);
    expect($failures[1])->toBe($releaseFailure);
});

test('acknowledges a batch with positional entry IDs even when deliveries share a transport ID', function (): void {
    // --- Arrange ---
    $queueUrl = 'http://localhost:4566/123456789012/warehouse-orders';
    $commands = [];
    $sqsHandler = new MockHandler([
        function (CommandInterface $command) use (&$commands): Result {
            $commands[] = $command;

            return new Result([
                'Successful' => [['Id' => '0'], ['Id' => '1']],
                'Failed' => [],
            ]);
        },
    ]);
    $driver = snsSqsDriver(new MockHandler, $sqsHandler, fifo: false);
    $receipts = [
        new Receipt($queueUrl, 'handle-1'),
        new Receipt($queueUrl, 'handle-2'),
    ];
    $calls = 0;
    $settledReceipts = null;
    $failure = null;

    // --- Act ---
    $driver->acknowledgeBatch(
        $receipts,
        function (array $settled, ?Throwable $exception) use (&$calls, &$settledReceipts, &$failure): void {
            $calls++;
            $settledReceipts = $settled;
            $failure = $exception;
        },
    );
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($driver->settlementBatchSize())->toBe(10);
    expect($calls)->toBe(1);
    expect($settledReceipts)->toBe($receipts);
    expect($failure)->toBeNull();
    expect($commands)->toHaveCount(1);
    expect($commands[0]->getName())->toBe('DeleteMessageBatch');
    expect($commands[0]->get('QueueUrl'))->toBe($queueUrl);
    expect($commands[0]->get('Entries'))->toBe([
        ['Id' => '0', 'ReceiptHandle' => 'handle-1'],
        ['Id' => '1', 'ReceiptHandle' => 'handle-2'],
    ]);
});

test('chunks batch acknowledgments into ten-entry SQS requests', function (): void {
    // --- Arrange ---
    $queueUrl = 'http://localhost:4566/123456789012/warehouse-orders.fifo';
    $commands = [];
    $sqsHandler = new MockHandler([
        function (CommandInterface $command) use (&$commands): Result {
            $commands[] = $command;

            return new Result([
                'Successful' => array_map(
                    static fn (int $index): array => ['Id' => (string) $index],
                    range(0, 9),
                ),
                'Failed' => [],
            ]);
        },
        function (CommandInterface $command) use (&$commands): Result {
            $commands[] = $command;

            return new Result([
                'Successful' => [['Id' => '0'], ['Id' => '1']],
                'Failed' => [],
            ]);
        },
    ]);
    $driver = snsSqsDriver(new MockHandler, $sqsHandler);
    $receipts = array_map(
        static fn (int $index): Receipt => new Receipt($queueUrl, "handle-$index"),
        range(1, 12),
    );
    $calls = 0;
    $settledReceipts = null;
    $failure = null;

    // --- Act ---
    $driver->acknowledgeBatch(
        $receipts,
        function (array $settled, ?Throwable $exception) use (&$calls, &$settledReceipts, &$failure): void {
            $calls++;
            $settledReceipts = $settled;
            $failure = $exception;
        },
    );

    for ($tick = 0; $tick < 5 && $calls === 0; $tick++) {
        $driver->waitForConsumerIo();
    }

    // --- Assert ---
    expect($calls)->toBe(1);
    expect($settledReceipts)->toBe($receipts);
    expect($failure)->toBeNull();
    expect($commands)->toHaveCount(2);
    expect($commands[0]->getName())->toBe('DeleteMessageBatch');
    expect($commands[0]->get('Entries'))->toHaveCount(10);
    expect(array_column($commands[0]->get('Entries'), 'Id'))->toBe(array_map(strval(...), range(0, 9)));
    expect($commands[1]->getName())->toBe('DeleteMessageBatch');
    expect($commands[1]->get('Entries'))->toBe([
        ['Id' => '0', 'ReceiptHandle' => 'handle-11'],
        ['Id' => '1', 'ReceiptHandle' => 'handle-12'],
    ]);
});

test('retries only transient partial acknowledgment failures without blocking another receive', function (): void {
    // --- Arrange ---
    $warehouseQueueUrl = 'http://localhost:4566/123456789012/warehouse-orders.fifo';
    $billingQueueUrl = 'http://localhost:4566/123456789012/billing-orders.fifo';
    $clock = 100.0;
    $deleteCommands = [];
    $sqsHandler = new MockHandler([
        function (CommandInterface $command) use (&$deleteCommands): Result {
            $deleteCommands[] = $command;

            return new Result([
                'Successful' => [['Id' => '0']],
                'Failed' => [[
                    'Id' => '1',
                    'SenderFault' => false,
                    'Code' => 'InternalError',
                    'Message' => 'SQS encountered an internal error.',
                ]],
            ]);
        },
        new Result(['QueueUrl' => $billingQueueUrl]),
        new Result(['Messages' => [sqsDelivery('B-99', 'billing-handle')]]),
        function (CommandInterface $command) use (&$deleteCommands): Result {
            $deleteCommands[] = $command;

            return new Result([
                'Successful' => [['Id' => '0']],
                'Failed' => [],
            ]);
        },
    ]);
    $driver = clockedSnsSqsDriver(new MockHandler, $sqsHandler, $clock);
    $receipts = [
        new Receipt($warehouseQueueUrl, 'handle-1'),
        new Receipt($warehouseQueueUrl, 'handle-2'),
    ];
    $calls = 0;
    $settledReceipts = null;
    $failure = null;
    $billingDeliveries = [];

    // --- Act ---
    $driver->acknowledgeBatch(
        $receipts,
        function (array $settled, ?Throwable $exception) use (&$calls, &$settledReceipts, &$failure): void {
            $calls++;
            $settledReceipts = $settled;
            $failure = $exception;
        },
    );
    $driver->waitForConsumerIo();

    $driver->receive(
        'billing-orders',
        function (array $received) use (&$billingDeliveries): void {
            $billingDeliveries = $received;
        },
        static function (): void {},
    );
    $driver->waitForConsumerIo();

    $settledBeforeDue = $calls;
    $clock += 0.05;
    $driver->waitForConsumerIo();
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($billingDeliveries)->toHaveCount(1);
    expect($billingDeliveries[0]->body)->toBe(snsSqsMessageBody('B-99'));
    expect($settledBeforeDue)->toBe(0);
    expect($calls)->toBe(1);
    expect($settledReceipts)->toBe($receipts);
    expect($failure)->toBeNull();
    expect($deleteCommands)->toHaveCount(2);
    expect($deleteCommands[1]->get('Entries'))->toBe([
        ['Id' => '0', 'ReceiptHandle' => 'handle-2'],
    ]);
});

test('reports permanent partial acknowledgment failures without retrying while preserving settled deliveries', function (): void {
    // --- Arrange ---
    $queueUrl = 'http://localhost:4566/123456789012/warehouse-orders.fifo';
    $commands = [];
    $sqsHandler = new MockHandler([
        function (CommandInterface $command) use (&$commands): Result {
            $commands[] = $command;

            return new Result([
                'Successful' => [['Id' => '0']],
                'Failed' => [[
                    'Id' => '1',
                    'SenderFault' => true,
                    'Code' => 'ReceiptHandleIsInvalid',
                    'Message' => 'The receipt handle has expired.',
                ]],
            ]);
        },
    ]);
    $driver = snsSqsDriver(new MockHandler, $sqsHandler);
    $receipts = [
        new Receipt($queueUrl, 'handle-1'),
        new Receipt($queueUrl, 'handle-2'),
    ];
    $calls = 0;
    $settledReceipts = null;
    $failure = null;

    // --- Act ---
    $driver->acknowledgeBatch(
        $receipts,
        function (array $settled, ?Throwable $exception) use (&$calls, &$settledReceipts, &$failure): void {
            $calls++;
            $settledReceipts = $settled;
            $failure = $exception;
        },
    );
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($calls)->toBe(1);
    expect($commands)->toHaveCount(1);
    expect($settledReceipts)->toBe([$receipts[0]]);
    expect($failure)->toBeInstanceOf(UnexpectedValueException::class);
    expect($failure->getMessage())->toContain('ReceiptHandleIsInvalid');
});

test('reports partial acknowledgment progress when transient partial retries are exhausted', function (): void {
    // --- Arrange ---
    $queueUrl = 'http://localhost:4566/123456789012/warehouse-orders.fifo';
    $clock = 100.0;
    $commands = [];
    $sqsHandler = new MockHandler([
        function (CommandInterface $command) use (&$commands): Result {
            $commands[] = $command;

            return new Result([
                'Successful' => [['Id' => '0']],
                'Failed' => [[
                    'Id' => '1',
                    'SenderFault' => false,
                    'Code' => 'InternalError',
                    'Message' => 'Temporary fault.',
                ]],
            ]);
        },
        function (CommandInterface $command) use (&$commands): Result {
            $commands[] = $command;

            return new Result([
                'Successful' => [],
                'Failed' => [[
                    'Id' => '0',
                    'SenderFault' => false,
                    'Code' => 'InternalError',
                    'Message' => 'Temporary fault.',
                ]],
            ]);
        },
        function (CommandInterface $command) use (&$commands): Result {
            $commands[] = $command;

            return new Result([
                'Successful' => [],
                'Failed' => [[
                    'Id' => '0',
                    'SenderFault' => false,
                    'Code' => 'InternalError',
                    'Message' => 'Temporary fault.',
                ]],
            ]);
        },
    ]);
    $driver = clockedSnsSqsDriver(new MockHandler, $sqsHandler, $clock);
    $receipts = [
        new Receipt($queueUrl, 'handle-1'),
        new Receipt($queueUrl, 'handle-2'),
    ];
    $calls = 0;
    $settledReceipts = null;
    $failure = null;

    // --- Act ---
    $driver->acknowledgeBatch(
        $receipts,
        function (array $settled, ?Throwable $exception) use (&$calls, &$settledReceipts, &$failure): void {
            $calls++;
            $settledReceipts = $settled;
            $failure = $exception;
        },
    );
    $driver->waitForConsumerIo();
    $clock += 0.05;
    $driver->waitForConsumerIo();
    $driver->waitForConsumerIo();
    $clock += 0.10;
    $driver->waitForConsumerIo();
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($calls)->toBe(1);
    expect($commands)->toHaveCount(3);
    expect($settledReceipts)->toBe([$receipts[0]]);
    expect($failure)->toBeInstanceOf(UnexpectedValueException::class);
    expect($failure->getMessage())->toContain('InternalError');
});

test('reports a whole-request batch acknowledgment error as a settlement failure', function (): void {
    // --- Arrange ---
    $queueUrl = 'http://localhost:4566/123456789012/warehouse-orders.fifo';
    $client = new SqsClient(snsSqsClientOptions());
    $sqsFailure = new SqsException(
        'Service unavailable.',
        $client->getCommand('DeleteMessageBatch'),
        ['response' => new Response(503)],
    );
    $driver = snsSqsDriver(new MockHandler, new MockHandler([$sqsFailure]));
    $receipts = [
        new Receipt($queueUrl, 'handle-1'),
    ];
    $calls = 0;
    $settledReceipts = null;
    $failure = null;

    // --- Act ---
    $driver->acknowledgeBatch(
        $receipts,
        function (array $settled, ?Throwable $exception) use (&$calls, &$settledReceipts, &$failure): void {
            $calls++;
            $settledReceipts = $settled;
            $failure = $exception;
        },
    );
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($calls)->toBe(1);
    expect($settledReceipts)->toBe([]);
    expect($failure)->toBe($sqsFailure);
});

test('releases a batch with zero visibility timeout and chunks beyond ten entries', function (): void {
    // --- Arrange ---
    $queueUrl = 'http://localhost:4566/123456789012/warehouse-orders.fifo';
    $commands = [];
    $sqsHandler = new MockHandler([
        function (CommandInterface $command) use (&$commands): Result {
            $commands[] = $command;

            return new Result([
                'Successful' => array_map(
                    static fn (int $index): array => ['Id' => (string) $index],
                    range(0, 9),
                ),
                'Failed' => [],
            ]);
        },
        function (CommandInterface $command) use (&$commands): Result {
            $commands[] = $command;

            return new Result([
                'Successful' => [['Id' => '0'], ['Id' => '1']],
                'Failed' => [],
            ]);
        },
    ]);
    $driver = snsSqsDriver(new MockHandler, $sqsHandler);
    $receipts = array_map(
        static fn (int $index): Receipt => new Receipt($queueUrl, "handle-$index"),
        range(1, 12),
    );
    $releasedCalls = 0;
    $failure = null;

    // --- Act ---
    $driver->releaseBatch(
        $receipts,
        function () use (&$releasedCalls): void {
            $releasedCalls++;
        },
        function (Throwable $exception) use (&$failure): void {
            $failure = $exception;
        },
    );

    for ($tick = 0; $tick < 5 && $releasedCalls === 0 && ! $failure instanceof Throwable; $tick++) {
        $driver->waitForConsumerIo();
    }

    // --- Assert ---
    expect($releasedCalls)->toBe(1);
    expect($failure)->toBeNull();
    expect($commands)->toHaveCount(2);
    expect($commands[0]->getName())->toBe('ChangeMessageVisibilityBatch');
    expect($commands[0]->get('Entries'))->toHaveCount(10);
    expect($commands[0]->get('Entries')[0])->toBe([
        'Id' => '0',
        'ReceiptHandle' => 'handle-1',
        'VisibilityTimeout' => 0,
    ]);
    expect($commands[1]->getName())->toBe('ChangeMessageVisibilityBatch');
    expect($commands[1]->get('Entries'))->toBe([
        ['Id' => '0', 'ReceiptHandle' => 'handle-11', 'VisibilityTimeout' => 0],
        ['Id' => '1', 'ReceiptHandle' => 'handle-12', 'VisibilityTimeout' => 0],
    ]);
});

test('retries only transient partial release failures until the batch succeeds', function (): void {
    // --- Arrange ---
    $queueUrl = 'http://localhost:4566/123456789012/warehouse-orders.fifo';
    $clock = 100.0;
    $commands = [];
    $sqsHandler = new MockHandler([
        function (CommandInterface $command) use (&$commands): Result {
            $commands[] = $command;

            return new Result([
                'Successful' => [['Id' => '0']],
                'Failed' => [[
                    'Id' => '1',
                    'SenderFault' => false,
                    'Code' => 'ServiceUnavailable',
                    'Message' => 'Retry shortly.',
                ]],
            ]);
        },
        function (CommandInterface $command) use (&$commands): Result {
            $commands[] = $command;

            return new Result([
                'Successful' => [['Id' => '0']],
                'Failed' => [],
            ]);
        },
    ]);
    $driver = clockedSnsSqsDriver(new MockHandler, $sqsHandler, $clock);
    $receipts = [
        new Receipt($queueUrl, 'handle-1'),
        new Receipt($queueUrl, 'handle-2'),
    ];
    $releasedCalls = 0;
    $failure = null;

    // --- Act ---
    $driver->releaseBatch(
        $receipts,
        function () use (&$releasedCalls): void {
            $releasedCalls++;
        },
        function (Throwable $exception) use (&$failure): void {
            $failure = $exception;
        },
    );
    $driver->waitForConsumerIo();
    $clock += 0.05;
    $driver->waitForConsumerIo();
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($releasedCalls)->toBe(1);
    expect($failure)->toBeNull();
    expect($commands)->toHaveCount(2);
    expect($commands[1]->get('Entries'))->toBe([
        ['Id' => '0', 'ReceiptHandle' => 'handle-2', 'VisibilityTimeout' => 0],
    ]);
});

test('reports a permanent partial release failure without retrying', function (): void {
    // --- Arrange ---
    $queueUrl = 'http://localhost:4566/123456789012/warehouse-orders.fifo';
    $commands = [];
    $sqsHandler = new MockHandler([
        function (CommandInterface $command) use (&$commands): Result {
            $commands[] = $command;

            return new Result([
                'Successful' => [['Id' => '0']],
                'Failed' => [[
                    'Id' => '1',
                    'SenderFault' => true,
                    'Code' => 'ReceiptHandleIsInvalid',
                    'Message' => 'Invalid receipt handle.',
                ]],
            ]);
        },
    ]);
    $driver = snsSqsDriver(new MockHandler, $sqsHandler);
    $receipts = [
        new Receipt($queueUrl, 'handle-1'),
        new Receipt($queueUrl, 'handle-2'),
    ];
    $releasedCalls = 0;
    $failure = null;

    // --- Act ---
    $driver->releaseBatch(
        $receipts,
        function () use (&$releasedCalls): void {
            $releasedCalls++;
        },
        function (Throwable $exception) use (&$failure): void {
            $failure = $exception;
        },
    );
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($releasedCalls)->toBe(0);
    expect($commands)->toHaveCount(1);
    expect($failure)->toBeInstanceOf(UnexpectedValueException::class);
    expect($failure->getMessage())->toContain('ReceiptHandleIsInvalid');
});

/**
 * @return array<string, mixed>
 */
function snsSqsClientOptions(?MockHandler $handler = null, int $retries = 0): array
{
    $options = [
        'version' => 'latest',
        'region' => 'us-east-1',
        'endpoint' => 'http://localhost:4566',
        'credentials' => false,
        'md5' => false,
        'retries' => $retries,
    ];

    if ($handler instanceof MockHandler) {
        $options['handler'] = $handler;
    }

    return $options;
}

function snsSqsDriver(
    MockHandler $snsHandler,
    ?MockHandler $sqsHandler = null,
    bool $fifo = true,
    int $sqsRetries = 0,
    int $receiveBatchSize = 10,
): SnsSqsDriver {
    config()->set('spoolrail.prefix', 'warehouse');

    $config = new ConnectionConfig('snssqs', [
        'region' => 'us-east-1',
        'account_id' => '123456789012',
        'fifo' => $fifo,
        'receive_batch_size' => $receiveBatchSize,
    ]);

    return new SnsSqsDriver(
        $config,
        new SnsClient(snsSqsClientOptions($snsHandler)),
        new SqsClient(snsSqsClientOptions($sqsHandler ?? new MockHandler, $sqsRetries)),
        Mockery::mock(CanManageTopology::class),
        app(OwnershipPrefix::class),
        new CurlMultiHandler(['select_timeout' => 0.001]),
        1,
    );
}

function clockedSnsSqsDriver(
    MockHandler $snsHandler,
    MockHandler $sqsHandler,
    float &$clock,
    bool $fifo = true,
): SnsSqsDriver {
    config()->set('spoolrail.prefix', 'warehouse');

    $config = new ConnectionConfig('snssqs', [
        'region' => 'us-east-1',
        'account_id' => '123456789012',
        'fifo' => $fifo,
    ]);

    return new class($config, new SnsClient(snsSqsClientOptions($snsHandler)), new SqsClient(snsSqsClientOptions($sqsHandler)), Mockery::mock(CanManageTopology::class), app(OwnershipPrefix::class), new CurlMultiHandler(['select_timeout' => 0.001]), 1, $clock) extends SnsSqsDriver
    {
        /** @var float */
        private mixed $clock;

        public function __construct(
            ConnectionConfig $config,
            SnsClient $sns,
            SqsClient $sqs,
            CanManageTopology $topology,
            OwnershipPrefix $ownershipPrefix,
            CurlMultiHandler $httpHandler,
            int $idleWaitMilliseconds,
            float &$clock,
        ) {
            parent::__construct($config, $sns, $sqs, $topology, $ownershipPrefix, $httpHandler, $idleWaitMilliseconds);
            $this->clock = &$clock;
        }

        protected function now(): float
        {
            return $this->clock;
        }
    };
}

function snsSqsMessageBody(string $reference = 'A-42'): string
{
    return json_encode([
        'id' => '01890a5d-ac96-774b-bcd0-48f622f3e798',
        'type' => 'order.created',
        'payload' => ['reference' => $reference],
        'published_at' => '2026-07-15T14:23:08.417Z',
    ], JSON_THROW_ON_ERROR);
}

/**
 * @return array<string, mixed>
 */
function sqsDelivery(
    string $reference = 'A-42',
    string $receiptHandle = 'receipt-handle',
    string $messageId = 'sqs-message-id',
): array {
    return [
        'MessageId' => $messageId,
        'ReceiptHandle' => $receiptHandle,
        'Body' => snsSqsMessageBody($reference),
        'MD5OfBody' => md5(snsSqsMessageBody($reference)),
        'MD5OfMessageAttributes' => '85d1348856b5682dbd05ea3f9b6886f8',
        'Attributes' => [
            'SentTimestamp' => '1784112188417',
            'ApproximateReceiveCount' => '2',
            'MessageGroupId' => 'order:42',
        ],
        'MessageAttributes' => [
            'correlation-id' => [
                'DataType' => 'String',
                'StringValue' => 'A-42',
            ],
        ],
    ];
}

/**
 * @return array{resource, string}
 */
function snsSqsLoopbackServer(): array
{
    $server = stream_socket_server('tcp://127.0.0.1:0', $errorNumber, $errorMessage);

    if (! is_resource($server)) {
        throw new RuntimeException("Could not start loopback server: $errorMessage ($errorNumber)");
    }

    stream_set_blocking($server, false);
    $address = stream_socket_get_name($server, false);

    if (! is_string($address)) {
        fclose($server);

        throw new RuntimeException('Could not determine loopback server address.');
    }

    return [$server, $address];
}

function snsSqsLoopbackDriver(string $address): SnsSqsDriver
{
    config()->set('spoolrail.prefix', 'warehouse');

    $config = new ConnectionConfig('snssqs', [
        'key' => 'test-key',
        'secret' => 'test-secret',
        'region' => 'us-east-1',
        'account_id' => '123456789012',
        'endpoint' => "http://$address",
        'request_timeout' => 3,
    ]);
    $httpHandler = new CurlMultiHandler(['select_timeout' => 0.005]);
    $sqs = new SqsClient([
        ...$config->clientOptions(),
        'retries' => 0,
        'http_handler' => new GuzzleHandler(new Client([
            'handler' => HandlerStack::create($httpHandler),
        ])),
    ]);

    return new SnsSqsDriver(
        $config,
        new SnsClient(snsSqsClientOptions(new MockHandler)),
        $sqs,
        Mockery::mock(CanManageTopology::class),
        app(OwnershipPrefix::class),
        $httpHandler,
        5,
    );
}

/**
 * @param  resource  $server
 * @param  array<int, array{socket: resource, buffer: string}>  $connections
 * @return list<array{socket: resource, target: string, body: string}>
 */
function snsSqsAcceptCompleteRequests(mixed $server, array &$connections): array
{
    while (is_resource($connection = @stream_socket_accept($server, 0))) {
        stream_set_blocking($connection, false);
        $connections[get_resource_id($connection)] = [
            'socket' => $connection,
            'buffer' => '',
        ];
    }

    $completed = [];

    foreach ($connections as $id => $entry) {
        $socket = $entry['socket'];
        $buffer = $entry['buffer'];

        while (is_string($chunk = fread($socket, 8_192)) && $chunk !== '') {
            $buffer .= $chunk;
        }

        $connections[$id]['buffer'] = $buffer;
        $headerEnd = strpos($buffer, "\r\n\r\n");

        if ($headerEnd !== false) {
            $headers = substr($buffer, 0, $headerEnd);
            $contentLength = preg_match('/^content-length:\s*(\d+)\r?$/im', $headers, $matches) === 1
                ? (int) $matches[1]
                : 0;

            if (strlen($buffer) >= $headerEnd + 4 + $contentLength) {
                $target = preg_match('/^x-amz-target:\s*([^\r\n]+)/im', $headers, $targetMatches) === 1
                    ? trim($targetMatches[1])
                    : '';
                $body = substr($buffer, $headerEnd + 4, $contentLength);
                unset($connections[$id]);
                $completed[] = [
                    'socket' => $socket,
                    'target' => $target,
                    'body' => $body,
                ];

                continue;
            }
        }

        if (feof($socket)) {
            fclose($socket);
            unset($connections[$id]);
        }
    }

    return $completed;
}

/**
 * @param  resource  $socket
 * @param  array<string, mixed>  $payload
 */
function snsSqsRespondJson(mixed $socket, array $payload): void
{
    $body = json_encode($payload, JSON_THROW_ON_ERROR);
    $length = strlen($body);
    $remaining = "HTTP/1.1 200 OK\r\n"
        ."Content-Type: application/x-amz-json-1.0\r\n"
        ."Content-Length: $length\r\n"
        ."Connection: close\r\n\r\n"
        .$body;

    while ($remaining !== '') {
        $written = @fwrite($socket, $remaining);

        if ($written === false || $written === 0) {
            break;
        }

        $remaining = substr($remaining, $written);
    }

    fclose($socket);
}
