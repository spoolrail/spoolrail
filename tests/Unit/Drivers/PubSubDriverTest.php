<?php

declare(strict_types=1);

use Google\ApiCore\ApiException;
use Google\ApiCore\InsecureCredentialsWrapper;
use Google\ApiCore\Transport\TransportInterface;
use Google\Cloud\Core\Exception\ServiceException;
use Google\Cloud\PubSub\PubSubClient;
use Google\Cloud\PubSub\Topic;
use Google\Cloud\PubSub\V1\Client\SubscriberClient;
use Google\Rpc\Code;
use GuzzleHttp\Exception\ClientException;
use GuzzleHttp\Handler\CurlMultiHandler;
use GuzzleHttp\Handler\MockHandler as GuzzleMockHandler;
use GuzzleHttp\Promise\Create;
use GuzzleHttp\Promise\Promise;
use GuzzleHttp\Promise\PromiseInterface;
use GuzzleHttp\Promise\RejectedPromise;
use GuzzleHttp\Psr7\Response;
use Psr\Http\Message\RequestInterface;
use Spoolrail\Spoolrail\Contracts\CanManageTopology;
use Spoolrail\Spoolrail\Delivery;
use Spoolrail\Spoolrail\Drivers\PubSubDriver;
use Spoolrail\Spoolrail\Enums\PublicationOutcome;
use Spoolrail\Spoolrail\Exceptions\PublicationException;
use Spoolrail\Spoolrail\PubSub\ConnectionConfig;
use Spoolrail\Spoolrail\PubSub\Receipt;
use Spoolrail\Spoolrail\Topology\OwnershipPrefix;

test('limits each Pub/Sub publication to the publish timeout', function (): void {
    // --- Arrange ---
    $timeout = null;
    $httpHandler = static function (RequestInterface $request, array $options) use (&$timeout): PromiseInterface {
        $timeout = $options['timeout'] ?? null;

        return Create::promiseFor(new Response(200, [], '{"messageIds":["message-1"]}'));
    };
    $publisher = new PubSubClient([
        'projectId' => 'spoolrail',
        'transport' => 'rest',
        'credentials' => new InsecureCredentialsWrapper,
        'transportConfig' => ['rest' => ['httpHandler' => $httpHandler]],
    ]);
    $driver = pubSubDriver($publisher, publishTimeout: 15);

    // --- Act ---
    $driver->publish('orders', pubSubMessageBody(), []);

    // --- Assert ---
    expect($timeout)->toEqual(15);
});

test('reports an explicit Pub/Sub refusal as rejected', function (): void {
    // --- Arrange ---
    $failure = new ServiceException('Permission denied.', Code::PERMISSION_DENIED);
    $topic = Mockery::mock(Topic::class);
    $topic->expects('publish')->once()->andThrow($failure);
    $publisher = Mockery::mock(PubSubClient::class);
    $publisher->expects('topic')->with('orders')->andReturn($topic);
    $driver = pubSubDriver($publisher);

    // --- Act ---
    $caught = null;

    try {
        $driver->publish('orders', pubSubMessageBody(), []);
    } catch (PublicationException $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught?->outcome)->toBe(PublicationOutcome::Rejected);
    expect($caught?->getPrevious())->toBe($failure);
});

test('reports an uncertain Pub/Sub transport failure as unknown', function (): void {
    // --- Arrange ---
    $failure = new ServiceException('Service unavailable.', Code::UNAVAILABLE);
    $topic = Mockery::mock(Topic::class);
    $topic->expects('publish')->once()->andThrow($failure);
    $publisher = Mockery::mock(PubSubClient::class);
    $publisher->expects('topic')->with('orders')->andReturn($topic);
    $driver = pubSubDriver($publisher);

    // --- Act ---
    $caught = null;

    try {
        $driver->publish('orders', pubSubMessageBody(), []);
    } catch (PublicationException $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught?->outcome)->toBe(PublicationOutcome::Unknown);
    expect($caught?->getPrevious())->toBe($failure);
});

test('reports Pub/Sub resource exhaustion as not sent so publication can retry', function (): void {
    // --- Arrange ---
    $failure = new ServiceException('Quota exceeded.', Code::RESOURCE_EXHAUSTED);
    $topic = Mockery::mock(Topic::class);
    $topic->expects('publish')->once()->andThrow($failure);
    $publisher = Mockery::mock(PubSubClient::class);
    $publisher->expects('topic')->with('orders')->andReturn($topic);
    $driver = pubSubDriver($publisher);

    // --- Act ---
    $caught = null;

    try {
        $driver->publish('orders', pubSubMessageBody(), []);
    } catch (PublicationException $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught?->outcome)->toBe(PublicationOutcome::NotSent);
    expect($caught?->getPrevious())->toBe($failure);
});

test('reports a Pub/Sub authentication domain failure as not sent', function (): void {
    // --- Arrange ---
    $failure = new DomainException('OpenSSL unable to validate key');
    $topic = Mockery::mock(Topic::class);
    $topic->expects('publish')->once()->andThrow($failure);
    $publisher = Mockery::mock(PubSubClient::class);
    $publisher->expects('topic')->with('orders')->andReturn($topic);
    $driver = pubSubDriver($publisher);

    // --- Act ---
    $caught = null;

    try {
        $driver->publish('orders', pubSubMessageBody(), []);
    } catch (PublicationException $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught?->outcome)->toBe(PublicationOutcome::NotSent);
    expect($caught?->getPrevious())->toBe($failure);
});

test('reports an unknown outcome when Pub/Sub returns no message ID', function (): void {
    // --- Arrange ---
    $topic = Mockery::mock(Topic::class);
    $topic->expects('publish')->once()->andReturn(['messageIds' => []]);
    $publisher = Mockery::mock(PubSubClient::class);
    $publisher->expects('topic')->with('orders')->andReturn($topic);
    $driver = pubSubDriver($publisher);

    // --- Act ---
    $caught = null;

    try {
        $driver->publish('orders', pubSubMessageBody(), []);
    } catch (PublicationException $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught?->outcome)->toBe(PublicationOutcome::Unknown);
    expect($caught?->getPrevious()?->getMessage())->toContain('returned no message ID');
});

test('receives a native Pub/Sub batch and acknowledges one delivery', function (): void {
    // --- Arrange ---
    $handler = new GuzzleMockHandler([
        pubSubPullResponse(),
        new Response(200, ['Content-Type' => 'application/json'], '{}'),
    ]);
    $driver = pubSubDriver(subscriberHandler: $handler, receiveBatchSize: 2);
    $deliveries = [];

    // --- Act ---
    $driver->receive('warehouse-orders', function (array $received) use (&$deliveries): void {
        $deliveries = $received;
    }, static function (): void {});
    $driver->waitForConsumerIo();

    $acknowledged = false;
    $driver->acknowledge(
        $deliveries[0]->receipt,
        function () use (&$acknowledged): void {
            $acknowledged = true;
        },
        static function (): void {},
    );
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($deliveries)->toHaveCount(2);
    expect($deliveries[0]->body)->toBe(pubSubMessageBody());
    expect($deliveries[0]->headers)->toBe(['correlation-id' => 'A-42']);
    expect($deliveries[0]->transportMessageId)->toBe('pubsub-message-id');
    expect($deliveries[0]->transportPublishedAt?->format('Y-m-d H:i:s.v'))->toBe('2026-07-15 14:23:08.417');
    expect($deliveries[0]->redelivered)->toBeTrue();
    expect($deliveries[0]->orderingKey)->toBe('order:42');
    expect($acknowledged)->toBeTrue();
    expect((string) $handler->getLastRequest()?->getBody())
        ->toContain('"ackIds":["ack-id"]');
});

test('keeps a sibling Pub/Sub receive usable after one subscription returns an invalid delivery', function (): void {
    // --- Arrange ---
    $invalidResponse = new Response(
        200,
        ['Content-Type' => 'application/json'],
        json_encode([
            'receivedMessages' => [[
                'message' => [
                    'data' => base64_encode(pubSubMessageBody()),
                    'messageId' => 'invalid-message',
                ],
            ]],
        ], JSON_THROW_ON_ERROR),
    );
    $handler = new GuzzleMockHandler([
        $invalidResponse,
        pubSubPullResponse(1),
    ]);
    $driver = pubSubDriver(subscriberHandler: $handler);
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
    expect($billingDeliveries[0]->body)->toBe(pubSubMessageBody());
});

test('reports a permanent exactly-once acknowledgment failure for its delivery', function (): void {
    // --- Arrange ---
    $handler = new GuzzleMockHandler([
        pubSubPullResponse(1),
        static function ($request): RejectedPromise {
            $response = new Response(400, ['Content-Type' => 'application/json'], json_encode([
                'error' => [
                    'code' => 400,
                    'message' => 'The acknowledgment ID has expired.',
                    'status' => 'INVALID_ARGUMENT',
                ],
            ], JSON_THROW_ON_ERROR));

            return new RejectedPromise(new ClientException(
                'The acknowledgment ID has expired.',
                $request,
                $response,
            ));
        },
    ]);
    $driver = pubSubDriver(subscriberHandler: $handler);
    $delivery = null;
    $driver->receive('warehouse-orders', function (array $deliveries) use (&$delivery): void {
        $delivery = $deliveries[0];
    }, static function (): void {});
    $driver->waitForConsumerIo();

    // --- Act ---
    $failure = null;
    $driver->acknowledge(
        $delivery->receipt,
        static function (): void {},
        function (Throwable $exception) use (&$failure): void {
            $failure = $exception;
        },
    );
    for ($tick = 0; $tick < 5 && ! $failure instanceof Throwable; $tick++) {
        $driver->waitForConsumerIo();
    }

    // --- Assert ---
    expect($failure)->toBeInstanceOf(ApiException::class);
    expect($failure->getCode())->toBe(Code::INVALID_ARGUMENT);
});

test('retries a transient exactly-once acknowledgment without blocking another receive', function (): void {
    // --- Arrange ---
    $handler = new GuzzleMockHandler([
        pubSubPullResponse(1),
        static function ($request): RejectedPromise {
            $response = new Response(503, ['Content-Type' => 'application/json'], json_encode([
                'error' => [
                    'code' => 503,
                    'message' => 'Pub/Sub is temporarily unavailable.',
                    'status' => 'UNAVAILABLE',
                ],
            ], JSON_THROW_ON_ERROR));

            return new RejectedPromise(new ClientException(
                'Pub/Sub is temporarily unavailable.',
                $request,
                $response,
            ));
        },
        pubSubPullResponse(1),
        new Response(200, ['Content-Type' => 'application/json'], '{}'),
    ]);
    $driver = pubSubDriver(subscriberHandler: $handler);
    $warehouse = null;
    $billing = null;
    $acknowledged = false;
    $failure = null;
    $driver->receive('warehouse-orders', function (array $deliveries) use (&$warehouse): void {
        $warehouse = $deliveries[0];
    }, static function (): void {});
    $driver->waitForConsumerIo();

    // --- Act ---
    $driver->acknowledge(
        $warehouse->receipt,
        function () use (&$acknowledged): void {
            $acknowledged = true;
        },
        function (Throwable $exception) use (&$failure): void {
            $failure = $exception;
        },
    );
    $driver->waitForConsumerIo();
    $driver->receive('billing-orders', function (array $deliveries) use (&$billing): void {
        $billing = $deliveries[0];
    }, static function (): void {});
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($billing)->toBeInstanceOf(Delivery::class);
    expect($acknowledged)->toBeFalse();
    expect($failure)->toBeNull();

    usleep(1_100_000);

    for ($tick = 0; $tick < 5 && ! $acknowledged && ! $failure instanceof Throwable; $tick++) {
        $driver->waitForConsumerIo();
    }

    expect($acknowledged)->toBeTrue();
    expect($failure)->toBeNull();
    $driver->close();
});

test('preserves an exactly-once acknowledgment retry when a due attempt fails synchronously', function (): void {
    // --- Arrange ---
    $handler = new GuzzleMockHandler([
        pubSubPullResponse(1),
        new RejectedPromise(new ApiException(
            'Pub/Sub is temporarily unavailable.',
            Code::UNAVAILABLE,
            'UNAVAILABLE',
        )),
        static function (): never {
            throw new ApiException(
                'Pub/Sub is temporarily unavailable.',
                Code::UNAVAILABLE,
                'UNAVAILABLE',
            );
        },
        new Response(200, ['Content-Type' => 'application/json'], '{}'),
    ]);
    $driver = pubSubDriver(subscriberHandler: $handler);
    $delivery = null;
    $acknowledged = false;
    $failure = null;
    $driver->receive('warehouse-orders', function (array $deliveries) use (&$delivery): void {
        $delivery = $deliveries[0];
    }, static function (): void {});
    $driver->waitForConsumerIo();

    // --- Act ---
    $driver->acknowledge(
        $delivery->receipt,
        function () use (&$acknowledged): void {
            $acknowledged = true;
        },
        function (Throwable $exception) use (&$failure): void {
            $failure = $exception;
        },
    );
    $driver->waitForConsumerIo();

    usleep(1_100_000);
    $driver->waitForConsumerIo();

    usleep(2_100_000);
    for ($tick = 0; $tick < 5 && ! $acknowledged && ! $failure instanceof Throwable; $tick++) {
        $driver->waitForConsumerIo();
    }

    // --- Assert ---
    expect($acknowledged)->toBeTrue();
    expect($failure)->toBeNull();
    $driver->close();
});

test('stops retrying a transient exactly-once acknowledgment before overshooting the acknowledgment deadline', function (): void {
    // --- Arrange ---
    $ackAttempts = 0;
    $transientFailure = static function () use (&$ackAttempts): RejectedPromise {
        $ackAttempts++;

        return new RejectedPromise(new ApiException(
            'Pub/Sub is temporarily unavailable.',
            Code::UNAVAILABLE,
            'UNAVAILABLE',
        ));
    };
    $handler = new GuzzleMockHandler([
        pubSubPullResponse(1),
        $transientFailure,
        $transientFailure,
        $transientFailure,
        $transientFailure,
        static function () use (&$ackAttempts): Response {
            $ackAttempts++;

            return new Response(200, ['Content-Type' => 'application/json'], '{}');
        },
    ]);
    $driver = clockedPubSubDriver(subscriberHandler: $handler, acknowledgmentDeadline: 10);
    $driver->now = 100.0;
    $delivery = null;
    $acknowledged = false;
    $failure = null;
    $driver->receive('warehouse-orders', function (array $deliveries) use (&$delivery): void {
        $delivery = $deliveries[0];
    }, static function (): void {});
    $driver->waitForConsumerIo();

    // --- Act ---
    $driver->acknowledge(
        $delivery->receipt,
        function () use (&$acknowledged): void {
            $acknowledged = true;
        },
        function (Throwable $exception) use (&$failure): void {
            $failure = $exception;
        },
    );
    $driver->waitForConsumerIo();

    foreach ([101.0, 103.0, 107.0] as $retryAt) {
        $driver->now = $retryAt;
        $driver->waitForConsumerIo();
    }

    $driver->now = 200.0;
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($acknowledged)->toBeFalse();
    expect($ackAttempts)->toBe(4);
    expect($failure)->toBeInstanceOf(ApiException::class);
    expect($failure->getCode())->toBe(Code::UNAVAILABLE);
    $driver->close();
});

test('does not schedule an acknowledgment retry that lands on the acknowledgment deadline', function (): void {
    // --- Arrange ---
    $ackAttempts = 0;
    $driver = null;
    $handler = new GuzzleMockHandler([
        pubSubPullResponse(1),
        static function () use (&$ackAttempts, &$driver): RejectedPromise {
            $ackAttempts++;
            $driver->now = 109.0;

            return new RejectedPromise(new ApiException(
                'Pub/Sub is temporarily unavailable.',
                Code::UNAVAILABLE,
                'UNAVAILABLE',
            ));
        },
        static function () use (&$ackAttempts): Response {
            $ackAttempts++;

            return new Response(200, ['Content-Type' => 'application/json'], '{}');
        },
    ]);
    $driver = clockedPubSubDriver(subscriberHandler: $handler, acknowledgmentDeadline: 10);
    $driver->now = 100.0;
    $delivery = null;
    $acknowledged = false;
    $failure = null;
    $driver->receive('warehouse-orders', function (array $deliveries) use (&$delivery): void {
        $delivery = $deliveries[0];
    }, static function (): void {});
    $driver->waitForConsumerIo();

    // --- Act ---
    $driver->acknowledge(
        $delivery->receipt,
        function () use (&$acknowledged): void {
            $acknowledged = true;
        },
        function (Throwable $exception) use (&$failure): void {
            $failure = $exception;
        },
    );
    $driver->waitForConsumerIo();

    $driver->now = 110.0;
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($acknowledged)->toBeFalse();
    expect($ackAttempts)->toBe(1);
    expect($failure)->toBeInstanceOf(ApiException::class);
    $driver->close();
});

test('counts elapsed time since receive against the acknowledgment retry budget', function (): void {
    // --- Arrange ---
    $ackAttempts = 0;
    $transientFailure = static function () use (&$ackAttempts): RejectedPromise {
        $ackAttempts++;

        return new RejectedPromise(new ApiException(
            'Pub/Sub is temporarily unavailable.',
            Code::UNAVAILABLE,
            'UNAVAILABLE',
        ));
    };
    $handler = new GuzzleMockHandler([
        pubSubPullResponse(1),
        $transientFailure,
        $transientFailure,
        static function () use (&$ackAttempts): Response {
            $ackAttempts++;

            return new Response(200, ['Content-Type' => 'application/json'], '{}');
        },
    ]);
    $driver = clockedPubSubDriver(subscriberHandler: $handler, acknowledgmentDeadline: 10);
    $driver->now = 100.0;
    $delivery = null;
    $acknowledged = false;
    $failure = null;
    $driver->receive('warehouse-orders', function (array $deliveries) use (&$delivery): void {
        $delivery = $deliveries[0];
    }, static function (): void {});
    $driver->waitForConsumerIo();

    // --- Act ---
    $driver->now = 107.0;
    $driver->acknowledge(
        $delivery->receipt,
        function () use (&$acknowledged): void {
            $acknowledged = true;
        },
        function (Throwable $exception) use (&$failure): void {
            $failure = $exception;
        },
    );
    $driver->waitForConsumerIo();

    $driver->now = 108.0;
    $driver->waitForConsumerIo();

    $driver->now = 120.0;
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($acknowledged)->toBeFalse();
    expect($ackAttempts)->toBe(2);
    expect($failure)->toBeInstanceOf(ApiException::class);
    $driver->close();
});

test('releases a Pub/Sub delivery through its acknowledgment deadline', function (): void {
    // --- Arrange ---
    $handler = new GuzzleMockHandler([
        pubSubPullResponse(1),
        new Response(200, ['Content-Type' => 'application/json'], '{}'),
    ]);
    $driver = pubSubDriver(subscriberHandler: $handler);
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
    expect((string) $handler->getLastRequest()?->getUri())
        ->toContain(':modifyAckDeadline');
    expect((string) $handler->getLastRequest()?->getBody())
        ->toContain('"ackIds":["ack-id"]');
});

test('acknowledges a batch of Pub/Sub deliveries in one request', function (): void {
    // --- Arrange ---
    $requests = [];
    $handler = new GuzzleMockHandler([
        pubSubPullResponse(3),
        static function (RequestInterface $request) use (&$requests): Response {
            $requests[] = $request;

            return new Response(200, ['Content-Type' => 'application/json'], '{}');
        },
    ]);
    $driver = pubSubDriver(subscriberHandler: $handler, receiveBatchSize: 3);
    $deliveries = [];
    $driver->receive('warehouse-orders', function (array $received) use (&$deliveries): void {
        $deliveries = $received;
    }, static function (): void {});
    $driver->waitForConsumerIo();

    // --- Act ---
    $receipts = array_map(static fn (Delivery $delivery): Receipt => $delivery->receipt, $deliveries);
    $calls = 0;
    $settled = [];
    $failure = null;
    $driver->acknowledgeBatch(
        $receipts,
        function (array $confirmed, ?Throwable $error) use (&$calls, &$settled, &$failure): void {
            $calls++;
            $settled = $confirmed;
            $failure = $error;
        },
    );
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($driver->settlementBatchSize())->toBe(100);
    expect($calls)->toBe(1);
    expect($failure)->toBeNull();
    expect($settled)->toBe($receipts);
    expect($requests)->toHaveCount(1);
    expect((string) $requests[0]->getUri())->toContain(':acknowledge');
    expect(json_decode((string) $requests[0]->getBody(), true, flags: JSON_THROW_ON_ERROR))
        ->toBe([
            'subscription' => 'projects/spoolrail/subscriptions/warehouse--warehouse-orders',
            'ackIds' => ['ack-id', 'ack-id-2', 'ack-id-3'],
        ]);
});

test('chunks batched acknowledgments to stay within the Pub/Sub request byte budget', function (): void {
    // --- Arrange ---
    $requests = [];
    $recordOk = static function (RequestInterface $request) use (&$requests): Response {
        $requests[] = $request;

        return new Response(200, ['Content-Type' => 'application/json'], '{}');
    };
    $handler = new GuzzleMockHandler([$recordOk, $recordOk]);
    $driver = pubSubDriver(subscriberHandler: $handler);
    $subscriptionPath = 'projects/spoolrail/subscriptions/warehouse--warehouse-orders';
    $ackOne = 'a'.str_repeat('1', 150_000);
    $ackTwo = 'b'.str_repeat('2', 150_000);
    $ackThree = 'c'.str_repeat('3', 150_000);
    $receipts = [
        new Receipt($subscriptionPath, $ackOne, 100.0),
        new Receipt($subscriptionPath, $ackTwo, 100.0),
        new Receipt($subscriptionPath, $ackThree, 100.0),
    ];

    // --- Act ---
    $calls = 0;
    $settled = [];
    $failure = null;
    $driver->acknowledgeBatch(
        $receipts,
        function (array $confirmed, ?Throwable $error) use (&$calls, &$settled, &$failure): void {
            $calls++;
            $settled = $confirmed;
            $failure = $error;
        },
    );
    for ($tick = 0; $tick < 5 && $calls === 0; $tick++) {
        $driver->waitForConsumerIo();
    }

    // --- Assert ---
    expect($calls)->toBe(1);
    expect($failure)->toBeNull();
    expect($settled)->toBe($receipts);
    expect($requests)->toHaveCount(2);
    expect(json_decode((string) $requests[0]->getBody(), true, flags: JSON_THROW_ON_ERROR)['ackIds'])
        ->toBe([$ackOne, $ackTwo]);
    expect(json_decode((string) $requests[1]->getBody(), true, flags: JSON_THROW_ON_ERROR)['ackIds'])
        ->toBe([$ackThree]);
});

test('retries only transiently failed ack IDs and settles absent IDs when Pub/Sub still enforces exactly-once after the setting is disabled', function (): void {
    // --- Arrange ---
    $requests = [];
    $handler = new GuzzleMockHandler([
        pubSubPullResponse(3),
        static function (RequestInterface $request) use (&$requests): Response {
            $requests[] = $request;

            return pubSubExactlyOnceAckIdFailureResponse([
                'ack-id-2' => 'TRANSIENT_FAILURE_INTERNAL',
            ]);
        },
        static function (RequestInterface $request) use (&$requests): Response {
            $requests[] = $request;

            return new Response(200, ['Content-Type' => 'application/json'], '{}');
        },
    ]);
    $driver = clockedPubSubDriver(subscriberHandler: $handler, acknowledgmentDeadline: 10, exactlyOnce: false);
    $driver->now = 100.0;
    $deliveries = [];
    $driver->receive('warehouse-orders', function (array $received) use (&$deliveries): void {
        $deliveries = $received;
    }, static function (): void {});
    $driver->waitForConsumerIo();

    // --- Act ---
    $receipts = array_map(static fn (Delivery $delivery): Receipt => $delivery->receipt, $deliveries);
    $calls = 0;
    $settled = [];
    $failure = null;
    $driver->acknowledgeBatch(
        $receipts,
        function (array $confirmed, ?Throwable $error) use (&$calls, &$settled, &$failure): void {
            $calls++;
            $settled = $confirmed;
            $failure = $error;
        },
    );
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($calls)->toBe(0);
    expect($requests)->toHaveCount(1);

    $driver->now = 101.0;
    $driver->waitForConsumerIo();

    expect($calls)->toBe(1);
    expect($failure)->toBeNull();
    expect($settled)->toBe([$receipts[0], $receipts[2], $receipts[1]]);
    expect($requests)->toHaveCount(2);
    expect(json_decode((string) $requests[1]->getBody(), true, flags: JSON_THROW_ON_ERROR)['ackIds'])
        ->toBe(['ack-id-2']);
    $driver->close();
});

test('reports confirmed deliveries alongside failure when an exactly-once batch mixes settled, transient, and permanent outcomes', function (): void {
    // --- Arrange ---
    $requests = [];
    $handler = new GuzzleMockHandler([
        pubSubPullResponse(3),
        static function (RequestInterface $request) use (&$requests): Response {
            $requests[] = $request;

            return pubSubExactlyOnceAckIdFailureResponse([
                'ack-id-2' => 'TRANSIENT_FAILURE_INTERNAL',
                'ack-id-3' => 'PERMANENT_FAILURE_INVALID_ACK_ID',
            ]);
        },
        static function (RequestInterface $request) use (&$requests): Response {
            $requests[] = $request;

            return new Response(200, ['Content-Type' => 'application/json'], '{}');
        },
    ]);
    $driver = clockedPubSubDriver(subscriberHandler: $handler, acknowledgmentDeadline: 10);
    $driver->now = 100.0;
    $deliveries = [];
    $driver->receive('warehouse-orders', function (array $received) use (&$deliveries): void {
        $deliveries = $received;
    }, static function (): void {});
    $driver->waitForConsumerIo();

    // --- Act ---
    $receipts = array_map(static fn (Delivery $delivery): Receipt => $delivery->receipt, $deliveries);
    $calls = 0;
    $settled = [];
    $failure = null;
    $driver->acknowledgeBatch(
        $receipts,
        function (array $confirmed, ?Throwable $error) use (&$calls, &$settled, &$failure): void {
            $calls++;
            $settled = $confirmed;
            $failure = $error;
        },
    );
    $driver->waitForConsumerIo();
    $driver->now = 101.0;
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($calls)->toBe(1);
    expect($settled)->toBe([$receipts[0], $receipts[1]]);
    expect($failure)->toBeInstanceOf(ApiException::class);
    expect($failure->getCode())->toBe(Code::INVALID_ARGUMENT);
    expect($requests)->toHaveCount(2);
    expect(json_decode((string) $requests[1]->getBody(), true, flags: JSON_THROW_ON_ERROR)['ackIds'])
        ->toBe(['ack-id-2']);
    $driver->close();
});

test('stops retrying a transient exactly-once per-ack-ID failure that exceeds the acknowledgment deadline', function (): void {
    // --- Arrange ---
    $requests = [];
    $handler = new GuzzleMockHandler([
        pubSubPullResponse(2),
        static function (RequestInterface $request) use (&$requests): Response {
            $requests[] = $request;

            return pubSubExactlyOnceAckIdFailureResponse([
                'ack-id-2' => 'TRANSIENT_FAILURE_INTERNAL',
            ]);
        },
    ]);
    $driver = clockedPubSubDriver(subscriberHandler: $handler, acknowledgmentDeadline: 10);
    $driver->now = 100.0;
    $deliveries = [];
    $driver->receive('warehouse-orders', function (array $received) use (&$deliveries): void {
        $deliveries = $received;
    }, static function (): void {});
    $driver->waitForConsumerIo();

    // --- Act ---
    $receipts = array_map(static fn (Delivery $delivery): Receipt => $delivery->receipt, $deliveries);
    $calls = 0;
    $settled = [];
    $failure = null;
    $driver->now = 109.0;
    $driver->acknowledgeBatch(
        $receipts,
        function (array $confirmed, ?Throwable $error) use (&$calls, &$settled, &$failure): void {
            $calls++;
            $settled = $confirmed;
            $failure = $error;
        },
    );
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($calls)->toBe(1);
    expect($settled)->toBe([$receipts[0]]);
    expect($failure)->toBeInstanceOf(ApiException::class);
    expect($requests)->toHaveCount(1);
    $driver->close();
});

test('retries only deliveries within their acknowledgment deadline budget after a transient batch RPC error', function (): void {
    // --- Arrange ---
    $requests = [];
    $handler = new GuzzleMockHandler([
        static function (RequestInterface $request) use (&$requests): Response {
            $requests[] = $request;

            return new Response(503, ['Content-Type' => 'application/json'], json_encode([
                'error' => [
                    'code' => 503,
                    'message' => 'Pub/Sub is temporarily unavailable.',
                    'status' => 'UNAVAILABLE',
                ],
            ], JSON_THROW_ON_ERROR));
        },
        static function (RequestInterface $request) use (&$requests): Response {
            $requests[] = $request;

            return new Response(200, ['Content-Type' => 'application/json'], '{}');
        },
    ]);
    $driver = clockedPubSubDriver(subscriberHandler: $handler, acknowledgmentDeadline: 10);
    $subscriptionPath = 'projects/spoolrail/subscriptions/warehouse--warehouse-orders';
    $expiredReceipt = new Receipt($subscriptionPath, 'ack-expired', 100.0);
    $freshReceipt = new Receipt($subscriptionPath, 'ack-fresh', 105.0);

    // --- Act ---
    $calls = 0;
    $settled = [];
    $failure = null;
    $driver->now = 109.0;
    $driver->acknowledgeBatch(
        [$expiredReceipt, $freshReceipt],
        function (array $confirmed, ?Throwable $error) use (&$calls, &$settled, &$failure): void {
            $calls++;
            $settled = $confirmed;
            $failure = $error;
        },
    );
    $driver->waitForConsumerIo();
    $driver->now = 110.0;
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($calls)->toBe(1);
    expect($settled)->toBe([$freshReceipt]);
    expect($failure)->toBeInstanceOf(ApiException::class);
    expect($failure->getCode())->toBe(Code::UNAVAILABLE);
    expect($requests)->toHaveCount(2);
    expect(json_decode((string) $requests[1]->getBody(), true, flags: JSON_THROW_ON_ERROR)['ackIds'])
        ->toBe(['ack-fresh']);
    $driver->close();
});

test('releases a batch of Pub/Sub deliveries in one modifyAckDeadline request', function (): void {
    // --- Arrange ---
    $requests = [];
    $handler = new GuzzleMockHandler([
        pubSubPullResponse(3),
        static function (RequestInterface $request) use (&$requests): Response {
            $requests[] = $request;

            return new Response(200, ['Content-Type' => 'application/json'], '{}');
        },
    ]);
    $driver = pubSubDriver(subscriberHandler: $handler, receiveBatchSize: 3);
    $deliveries = [];
    $driver->receive('warehouse-orders', function (array $received) use (&$deliveries): void {
        $deliveries = $received;
    }, static function (): void {});
    $driver->waitForConsumerIo();

    // --- Act ---
    $releasedCalls = 0;
    $failure = null;
    $driver->releaseBatch(
        array_map(static fn (Delivery $delivery): Receipt => $delivery->receipt, $deliveries),
        function () use (&$releasedCalls): void {
            $releasedCalls++;
        },
        function (Throwable $exception) use (&$failure): void {
            $failure = $exception;
        },
    );
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($releasedCalls)->toBe(1);
    expect($failure)->toBeNull();
    expect($requests)->toHaveCount(1);
    expect((string) $requests[0]->getUri())->toContain(':modifyAckDeadline');
    expect(json_decode((string) $requests[0]->getBody(), true, flags: JSON_THROW_ON_ERROR))
        ->toBe([
            'subscription' => 'projects/spoolrail/subscriptions/warehouse--warehouse-orders',
            'ackIds' => ['ack-id', 'ack-id-2', 'ack-id-3'],
        ]);
});

test('releases Pub/Sub messages that an open receive returns while the driver closes', function (): void {
    // --- Arrange ---
    $openReceive = new Promise;
    $requests = [];
    $handler = new GuzzleMockHandler([
        static fn (): Promise => $openReceive,
        static function (RequestInterface $request) use (&$requests): Response {
            $requests[] = $request;

            return new Response(200, ['Content-Type' => 'application/json'], '{}');
        },
    ]);
    $driver = pubSubDriver(subscriberHandler: $handler);
    $receivedCalls = 0;
    $driver->receive('warehouse-orders', function () use (&$receivedCalls): void {
        $receivedCalls++;
    }, static function (): void {});
    $driver->waitForConsumerIo();

    // --- Act ---
    $openReceive->resolve(pubSubPullResponse(1));
    $driver->close();

    // --- Assert ---
    expect($receivedCalls)->toBe(0);
    expect($requests)->toHaveCount(1);
    expect((string) $requests[0]->getUri())->toContain(':modifyAckDeadline');
    expect(json_decode((string) $requests[0]->getBody(), true, flags: JSON_THROW_ON_ERROR)['ackIds'])
        ->toBe(['ack-id']);
});

test('chunks batched releases within the Pub/Sub request byte budget and reports failures once', function (): void {
    // --- Arrange ---
    $requests = [];
    $handler = new GuzzleMockHandler([
        static function (RequestInterface $request) use (&$requests): Response {
            $requests[] = $request;

            return new Response(200, ['Content-Type' => 'application/json'], '{}');
        },
        static function (RequestInterface $request) use (&$requests): Response {
            $requests[] = $request;

            return new Response(503, ['Content-Type' => 'application/json'], json_encode([
                'error' => [
                    'code' => 503,
                    'message' => 'Pub/Sub is temporarily unavailable.',
                    'status' => 'UNAVAILABLE',
                ],
            ], JSON_THROW_ON_ERROR));
        },
    ]);
    $driver = pubSubDriver(subscriberHandler: $handler);
    $subscriptionPath = 'projects/spoolrail/subscriptions/warehouse--warehouse-orders';
    $ackOne = 'a'.str_repeat('1', 150_000);
    $ackTwo = 'b'.str_repeat('2', 150_000);
    $ackThree = 'c'.str_repeat('3', 150_000);
    $receipts = [
        new Receipt($subscriptionPath, $ackOne, 100.0),
        new Receipt($subscriptionPath, $ackTwo, 100.0),
        new Receipt($subscriptionPath, $ackThree, 100.0),
    ];

    // --- Act ---
    $releasedCalls = 0;
    $failures = [];
    $driver->releaseBatch(
        $receipts,
        function () use (&$releasedCalls): void {
            $releasedCalls++;
        },
        function (Throwable $exception) use (&$failures): void {
            $failures[] = $exception;
        },
    );
    for ($tick = 0; $tick < 5 && $failures === []; $tick++) {
        $driver->waitForConsumerIo();
    }

    // --- Assert ---
    expect($releasedCalls)->toBe(0);
    expect($failures)->toHaveCount(1);
    expect($failures[0])->toBeInstanceOf(ApiException::class);
    expect($requests)->toHaveCount(2);
    expect(json_decode((string) $requests[0]->getBody(), true, flags: JSON_THROW_ON_ERROR)['ackIds'])
        ->toBe([$ackOne, $ackTwo]);
    expect(json_decode((string) $requests[1]->getBody(), true, flags: JSON_THROW_ON_ERROR)['ackIds'])
        ->toBe([$ackThree]);
});

test('retries transient acknowledgment errors on standard subscriptions too', function (): void {
    // --- Arrange ---
    $requests = [];
    $handler = new GuzzleMockHandler([
        pubSubPullResponse(1),
        static function (RequestInterface $request) use (&$requests): Response {
            $requests[] = $request;

            return new Response(503, ['Content-Type' => 'application/json'], json_encode([
                'error' => [
                    'code' => 503,
                    'message' => 'Pub/Sub is temporarily unavailable.',
                    'status' => 'UNAVAILABLE',
                ],
            ], JSON_THROW_ON_ERROR));
        },
        static function (RequestInterface $request) use (&$requests): Response {
            $requests[] = $request;

            return new Response(200, ['Content-Type' => 'application/json'], '{}');
        },
    ]);
    $driver = clockedPubSubDriver(subscriberHandler: $handler, acknowledgmentDeadline: 10, exactlyOnce: false);
    $driver->now = 100.0;
    $delivery = null;
    $driver->receive('warehouse-orders', function (array $received) use (&$delivery): void {
        $delivery = $received[0];
    }, static function (): void {});
    $driver->waitForConsumerIo();

    // --- Act ---
    $acknowledged = false;
    $failure = null;
    $driver->acknowledge(
        $delivery->receipt,
        function () use (&$acknowledged): void {
            $acknowledged = true;
        },
        function (Throwable $exception) use (&$failure): void {
            $failure = $exception;
        },
    );
    $driver->waitForConsumerIo();
    $driver->now = 101.0;
    $driver->waitForConsumerIo();

    // --- Assert ---
    expect($acknowledged)->toBeTrue();
    expect($failure)->toBeNull();
    expect($requests)->toHaveCount(2);
    $driver->close();
});

test('suppresses subscriber close errors during driver teardown', function (): void {
    config()->set('spoolrail.prefix', 'warehouse');

    $transport = Mockery::mock(TransportInterface::class);
    $transport->expects('close')->once()->andThrow(new RuntimeException('Already closed.'));
    $subscriber = new SubscriberClient([
        'transport' => $transport,
        'credentials' => new InsecureCredentialsWrapper,
    ]);

    $driver = new PubSubDriver(
        new ConnectionConfig('pubsub', ['project_id' => 'spoolrail']),
        Mockery::mock(PubSubClient::class),
        $subscriber,
        Mockery::mock(CanManageTopology::class),
        app(OwnershipPrefix::class),
        new CurlMultiHandler(['select_timeout' => 0.001]),
        1,
    );

    $driver->close();
});

function pubSubDriver(
    ?PubSubClient $publisher = null,
    ?GuzzleMockHandler $subscriberHandler = null,
    int $receiveBatchSize = 10,
    int $publishTimeout = 10,
): PubSubDriver {
    config()->set('spoolrail.prefix', 'warehouse');

    $config = new ConnectionConfig('pubsub', [
        'project_id' => 'spoolrail',
        'receive_batch_size' => $receiveBatchSize,
        'publish_timeout' => $publishTimeout,
    ]);
    $handler = $subscriberHandler ?? new GuzzleMockHandler;
    $options = $config->subscriberClientOptions($handler);
    $options['credentials'] = new InsecureCredentialsWrapper;

    return new PubSubDriver(
        $config,
        $publisher ?? Mockery::mock(PubSubClient::class),
        new SubscriberClient($options),
        Mockery::mock(CanManageTopology::class),
        app(OwnershipPrefix::class),
        new CurlMultiHandler(['select_timeout' => 0.001]),
        1,
    );
}

function clockedPubSubDriver(
    ?GuzzleMockHandler $subscriberHandler = null,
    int $acknowledgmentDeadline = 30,
    bool $exactlyOnce = true,
): ClockedPubSubDriver {
    config()->set('spoolrail.prefix', 'warehouse');

    $config = new ConnectionConfig('pubsub', [
        'project_id' => 'spoolrail',
        'acknowledgment_deadline' => $acknowledgmentDeadline,
        'exactly_once' => $exactlyOnce,
    ]);
    $handler = $subscriberHandler ?? new GuzzleMockHandler;
    $options = $config->subscriberClientOptions($handler);
    $options['credentials'] = new InsecureCredentialsWrapper;

    return new ClockedPubSubDriver(
        $config,
        Mockery::mock(PubSubClient::class),
        new SubscriberClient($options),
        Mockery::mock(CanManageTopology::class),
        app(OwnershipPrefix::class),
        new CurlMultiHandler(['select_timeout' => 0.001]),
        1,
    );
}

class ClockedPubSubDriver extends PubSubDriver
{
    public float $now = 0.0;

    #[Override]
    protected function now(): float
    {
        return $this->now;
    }
}

function pubSubMessageBody(string $reference = 'A-42'): string
{
    return json_encode([
        'id' => '01890a5d-ac96-774b-bcd0-48f622f3e798',
        'type' => 'order.created',
        'payload' => ['reference' => $reference],
        'published_at' => '2026-07-15T14:23:08.417Z',
    ], JSON_THROW_ON_ERROR);
}

function pubSubPullResponse(int $messages = 2): Response
{
    $received = [];

    for ($index = 0; $index < $messages; $index++) {
        $suffix = $index === 0 ? '' : '-'.($index + 1);
        $received[] = [
            'ackId' => "ack-id$suffix",
            'deliveryAttempt' => 2,
            'message' => [
                'data' => base64_encode(pubSubMessageBody($index === 0 ? 'A-42' : 'B-43')),
                'attributes' => ['correlation-id' => 'A-42'],
                'messageId' => "pubsub-message-id$suffix",
                'publishTime' => '2026-07-15T14:23:08.417Z',
                'orderingKey' => 'order:42',
            ],
        ];
    }

    return new Response(200, ['Content-Type' => 'application/json'], json_encode([
        'receivedMessages' => $received,
    ], JSON_THROW_ON_ERROR));
}

/** @param array<string, string> $metadata */
function pubSubExactlyOnceAckIdFailureResponse(array $metadata): Response
{
    return new Response(400, ['Content-Type' => 'application/json'], json_encode([
        'error' => [
            'code' => 400,
            'message' => 'Some acknowledgment IDs failed.',
            'status' => 'INVALID_ARGUMENT',
            'details' => [[
                '@type' => 'type.googleapis.com/google.rpc.ErrorInfo',
                'reason' => 'EXACTLY_ONCE_ACKID_FAILURE',
                'domain' => 'pubsub.googleapis.com',
                'metadata' => $metadata,
            ]],
        ],
    ], JSON_THROW_ON_ERROR));
}
