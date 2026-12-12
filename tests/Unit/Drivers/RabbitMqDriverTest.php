<?php

declare(strict_types=1);

use Carbon\CarbonImmutable;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Contracts\Foundation\Application;
use Illuminate\Queue\Events\JobProcessed;
use Illuminate\Support\Facades\Event;
use Illuminate\Support\Facades\Log;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Connection\AbstractConnection;
use PhpAmqpLib\Exception\AMQPBasicCancelException;
use PhpAmqpLib\Exception\AMQPChannelClosedException;
use PhpAmqpLib\Exception\AMQPHeartbeatMissedException;
use PhpAmqpLib\Exception\AMQPIOException;
use PhpAmqpLib\Exception\AMQPProtocolChannelException;
use PhpAmqpLib\Exception\AMQPTimeoutException;
use PhpAmqpLib\Message\AMQPMessage;
use PhpAmqpLib\Wire\AMQPTable;
use Spoolrail\Spoolrail\Contracts\CanManageTopology;
use Spoolrail\Spoolrail\Delivery;
use Spoolrail\Spoolrail\Drivers\RabbitMqDriver;
use Spoolrail\Spoolrail\Enums\PublicationOutcome;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Spoolrail\Spoolrail\Exceptions\PublicationException;
use Spoolrail\Spoolrail\Exceptions\TopologyException;
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\RabbitMq\ConnectionConfig;
use Spoolrail\Spoolrail\RabbitMq\Connector;
use Spoolrail\Spoolrail\RabbitMq\ConsumerConnection;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionConsumer;
use Spoolrail\Spoolrail\Tests\Fixtures\RecordingMessageHandler;
use Spoolrail\Spoolrail\Topology\OwnershipPrefix;

test('publishes a persistent message and waits for its confirmation', function (): void {
    $body = rabbitMqMessageBody('accepted');
    $headers = [
        'correlation-id' => 'A-42',
        'traceparent' => '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01',
    ];
    $channel = Mockery::mock(AMQPChannel::class);
    $native = Mockery::mock(AbstractConnection::class);
    $connector = Mockery::mock(Connector::class);

    $native->expects('channel')->once()->andReturn($channel);
    $native->expects('close')->once();
    $connector->expects('connect')->once()->andReturn($native);
    $channel->expects('confirm_select')->once();
    $channel->expects('set_nack_handler')->once();
    $channel->expects('basic_publish')
        ->once()
        ->withArgs(fn (AMQPMessage $message, string $exchange): bool => $message->getBody() === $body
            && $message->get('content_type') === 'application/json'
            && $message->get('delivery_mode') === AMQPMessage::DELIVERY_MODE_PERSISTENT
            && $message->get('message_id') === '01890a5d-ac96-774b-bcd0-48f622f3e798'
            && $message->get('type') === 'order.created'
            && $message->get('timestamp') === CarbonImmutable::parse('2026-07-15T14:23:08.417Z')->getTimestamp()
            && $message->get('application_headers')->getNativeData() === $headers
            && $exchange === 'orders');
    $channel->expects('wait_for_pending_acks')->once()->with(17);

    $driver = rabbitMqDriver($connector, publisherConfirmTimeout: 17);

    $driver->publish('orders', $body, $headers, 'order:42');
    $driver->close();
});

test('reports an unknown publication outcome when confirmation times out without retrying', function (): void {
    // --- Arrange ---
    $failure = new AMQPTimeoutException('Confirmation timed out.', 9);
    $channel = Mockery::mock(AMQPChannel::class);
    $native = Mockery::mock(AbstractConnection::class);
    $connector = Mockery::mock(Connector::class);

    $native->expects('channel')->once()->andReturn($channel);
    $native->expects('close')
        ->once()
        ->andThrow(new RuntimeException('Closing the uncertain connection failed.'));
    $connector->expects('connect')->once()->andReturn($native);
    $channel->allows('confirm_select');
    $channel->allows('set_nack_handler');
    $channel->allows('basic_publish');
    $channel->expects('wait_for_pending_acks')->once()->with(9)->andThrow($failure);

    $driver = rabbitMqDriver($connector, publisherConfirmTimeout: 9);

    // --- Act ---
    $caught = null;

    try {
        $driver->publish('orders', rabbitMqMessageBody(), []);
    } catch (Throwable $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught)->toBeInstanceOf(PublicationException::class);
    expect($caught?->outcome)->toBe(PublicationOutcome::Unknown);
    expect($caught?->getPrevious())->toBe($failure);
});

test('reports that a publication was not sent when connecting fails without retrying', function (): void {
    // --- Arrange ---
    $failure = new AMQPIOException(
        'stream_socket_client(): SSL operation failed: certificate verify failed',
    );
    $connector = Mockery::mock(Connector::class);

    $connector->expects('connect')->once()->andThrow($failure);

    $driver = rabbitMqDriver($connector);

    // --- Act ---
    $caught = null;

    try {
        $driver->publish('orders', rabbitMqMessageBody(), []);
    } catch (Throwable $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught)->toBeInstanceOf(PublicationException::class);
    expect($caught?->outcome)->toBe(PublicationOutcome::NotSent);
    expect($caught?->getPrevious())->toBe($failure);
});

test('maps an unsupported broker version during publish to a rejected publication', function (): void {
    // --- Arrange ---
    $failure = new TopologyException('RabbitMQ [4.2.9] is not supported; Spoolrail requires RabbitMQ 4.3.0 or later.');
    $connector = Mockery::mock(Connector::class);

    $connector->expects('connect')->once()->andThrow($failure);

    $driver = rabbitMqDriver($connector);

    // --- Act ---
    $caught = null;

    try {
        $driver->publish('orders', rabbitMqMessageBody(), []);
    } catch (Throwable $caught) {
    }

    // --- Assert ---
    expect($caught)->toBeInstanceOf(PublicationException::class);
    expect($caught?->outcome)->toBe(PublicationOutcome::Rejected);
    expect($caught?->getPrevious())->toBe($failure);
});

test('maps AMQP channel protocol rejections 403, 404, and 406 to a rejected publication', function (int $replyCode): void {
    // --- Arrange ---
    $failure = new AMQPProtocolChannelException($replyCode, 'Channel refused publication.', [60, 40]);
    $channel = Mockery::mock(AMQPChannel::class);
    $native = Mockery::mock(AbstractConnection::class);
    $connector = Mockery::mock(Connector::class);

    $native->expects('channel')->once()->andReturn($channel);
    $native->expects('close')->once();
    $connector->expects('connect')->once()->andReturn($native);
    $channel->allows('confirm_select');
    $channel->allows('set_nack_handler');
    $channel->allows('basic_publish');
    $channel->expects('wait_for_pending_acks')->once()->andThrow($failure);

    $driver = rabbitMqDriver($connector);

    // --- Act ---
    $caught = null;

    try {
        $driver->publish('orders', rabbitMqMessageBody(), []);
    } catch (PublicationException $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught?->outcome)->toBe(PublicationOutcome::Rejected);
    expect($caught?->getPrevious())->toBe($failure);
})->with([
    'access refused' => 403,
    'not found' => 404,
    'precondition failed' => 406,
]);

test('rejects an over-limit topic before opening a connection', function (): void {
    $connector = Mockery::mock(Connector::class);
    $connector->shouldNotReceive('connect');

    expect(fn () => rabbitMqDriver($connector)->publish(
        str_repeat('a', 256),
        rabbitMqMessageBody(),
        [],
    ))
        ->toThrow(ConfigurationException::class);
});

test('requires an ownership prefix before opening a consumer connection', function (): void {
    config()->set('spoolrail.prefix');

    $connector = Mockery::mock(Connector::class);
    $connector->shouldNotReceive('connect');
    $connector->shouldNotReceive('connectConsumer');

    expect(fn () => rabbitMqDriver($connector)->receive(
        'orders',
        static function (): void {},
        static function (): void {},
    ))
        ->toThrow(ConfigurationException::class);
});

test('turns a negative publisher confirmation into a publication rejection', function (): void {
    // --- Arrange ---
    $nack = null;
    $channel = Mockery::mock(AMQPChannel::class);
    $native = Mockery::mock(AbstractConnection::class);
    $connector = Mockery::mock(Connector::class);

    $native->expects('channel')->once()->andReturn($channel);
    $native->expects('close')->once();
    $connector->expects('connect')->once()->andReturn($native);
    $channel->allows('confirm_select');
    $channel->expects('set_nack_handler')
        ->once()
        ->andReturnUsing(function (Closure $handler) use (&$nack): void {
            $nack = $handler;
        });
    $channel->allows('basic_publish');
    $channel->expects('wait_for_pending_acks')
        ->once()
        ->andReturnUsing(function () use (&$nack): never {
            expect($nack)->toBeInstanceOf(Closure::class);

            $nack();

            throw new LogicException('Negative acknowledgement handler returned.');
        });

    $driver = rabbitMqDriver($connector);

    // --- Act ---
    $caught = null;

    try {
        $driver->publish('orders', rabbitMqMessageBody(), []);
    } catch (Throwable $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught)->toBeInstanceOf(PublicationException::class);
    expect($caught?->outcome)->toBe(PublicationOutcome::Rejected);
    expect($caught?->getPrevious())->toBeNull();
});

test('refreshes an idle publisher connection before publishing again', function (): void {
    $firstChannel = Mockery::mock(AMQPChannel::class);
    $secondChannel = Mockery::mock(AMQPChannel::class);
    $firstNative = Mockery::mock(AbstractConnection::class);
    $secondNative = Mockery::mock(AbstractConnection::class);
    $connector = Mockery::mock(Connector::class);

    $connector->expects('connect')->twice()->andReturn($firstNative, $secondNative);
    $firstNative->expects('channel')->once()->andReturn($firstChannel);
    $firstNative->expects('getHeartbeat')->once()->andReturn(5);
    $firstNative->expects('getLastActivity')->once()->andReturn(microtime(true) - 11);
    $firstNative->expects('close')->once();
    $secondNative->expects('channel')->once()->andReturn($secondChannel);
    $secondNative->expects('close')->once();

    foreach ([
        [$firstChannel, rabbitMqMessageBody('first')],
        [$secondChannel, rabbitMqMessageBody('second')],
    ] as [$channel, $body]) {
        $channel->expects('confirm_select')->once();
        $channel->expects('set_nack_handler')->once();
        $channel->expects('basic_publish')
            ->once()
            ->withArgs(static fn (AMQPMessage $message, string $exchange): bool => $message->getBody() === $body
                && $exchange === 'orders');
        $channel->expects('wait_for_pending_acks')->once()->with(60);
    }

    $driver = rabbitMqDriver($connector);
    $driver->publish('orders', rabbitMqMessageBody('first'), []);

    $driver->publish('orders', rabbitMqMessageBody('second'), []);
    $driver->close();
});

test('receives multiple subscriptions through separate RabbitMQ channels on one consumer connection', function (): void {
    // --- Arrange ---
    $callbacks = [];
    $firstChannel = Mockery::mock(AMQPChannel::class);
    $secondChannel = Mockery::mock(AMQPChannel::class);
    $native = Mockery::mock(ConsumerConnection::class);
    $connector = Mockery::mock(Connector::class);
    $connector->expects('connectConsumer')->once()->andReturn($native);
    $native->expects('channel')->twice()->andReturn($firstChannel, $secondChannel);
    $native->allows('getReadTimeout')->andReturn(120.0);
    $native->expects('waitForAnyChannel')->twice()->andReturn($firstChannel, $secondChannel);
    $native->expects('close')->once();

    foreach ([$firstChannel, $secondChannel] as $index => $channel) {
        $channel->expects('basic_qos')->once()->with(0, 23, false);
        $channel->expects('basic_consume')
            ->once()
            ->andReturnUsing(function (string $queue, mixed ...$arguments) use (&$callbacks): string {
                $callbacks[$queue] = $arguments[5];

                return $queue;
            });
        $channel->expects('wait')
            ->once()
            ->with(null, false, 120.0)
            ->andReturnUsing(function () use (&$callbacks, $channel, $index): void {
                $queues = array_keys($callbacks);
                $queue = $queues[$index];
                $delivery = new AMQPMessage("body:$queue", [
                    'message_id' => "id:$queue",
                    'timestamp' => 1_784_112_188,
                    'application_headers' => new AMQPTable(['correlation-id' => 'A-42']),
                ]);
                $delivery->setChannel($channel);
                $delivery->setDeliveryInfo($index + 1, true, 'orders', '');
                ($callbacks[$queue])($delivery);
            });
    }

    $driver = rabbitMqDriver($connector, prefetch: 23);
    $received = [];

    // --- Act ---
    foreach (['order-imports', 'billing-orders'] as $subscription) {
        $driver->receive($subscription, function (array $deliveries) use ($subscription, &$received): void {
            $received[$subscription] = $deliveries[0];
        }, static function (): void {});
    }
    $driver->waitForConsumerIo();
    $driver->waitForConsumerIo();
    $driver->close();

    // --- Assert ---
    expect($received)->toHaveKeys(['order-imports', 'billing-orders']);
    expect($received['order-imports']->body)->toContain('order-imports');
    expect($received['order-imports']->headers)->toBe(['correlation-id' => 'A-42']);
    expect($received['order-imports']->transportMessageId)->toContain('order-imports');
    expect($received['order-imports']->redelivered)->toBeTrue();
    expect($received['billing-orders']->body)->toContain('billing-orders');
});

test('buffers prefetched RabbitMQ messages behind logical receive attempts', function (): void {
    // --- Arrange ---
    $callback = null;
    $channel = Mockery::mock(AMQPChannel::class);
    $native = Mockery::mock(ConsumerConnection::class);
    $connector = Mockery::mock(Connector::class);
    $connector->expects('connectConsumer')->once()->andReturn($native);
    $native->expects('channel')->once()->andReturn($channel);
    $native->allows('getReadTimeout')->andReturn(120.0);
    $native->expects('waitForAnyChannel')->once()->andReturn($channel);
    $native->expects('close')->once();
    $channel->allows('basic_qos');
    $channel->expects('basic_consume')
        ->once()
        ->andReturnUsing(function (string $queue, mixed ...$arguments) use (&$callback): string {
            $callback = $arguments[5];

            return $queue;
        });
    $channel->expects('wait')->once()->with(null, false, 120.0)->andReturnUsing(
        function () use (&$callback, $channel): void {
            assert($callback instanceof Closure);

            foreach (['first', 'second'] as $tag => $body) {
                $message = new AMQPMessage($body);
                $message->setChannel($channel);
                $message->setDeliveryInfo($tag + 1, false, 'orders', '');
                $callback($message);
            }
        },
    );
    $driver = rabbitMqDriver($connector);
    $received = [];

    // --- Act ---
    $driver->receive('order-imports', function (array $deliveries) use (&$received): void {
        $received[] = $deliveries[0]->body;
    }, static function (): void {});
    $driver->waitForConsumerIo();
    $driver->receive('order-imports', function (array $deliveries) use (&$received): void {
        $received[] = $deliveries[0]->body;
    }, static function (): void {});
    $driver->close();

    // --- Assert ---
    expect($received)->toBe(['first', 'second']);
});

test('acknowledges deliveries with basic_ack and releases deliveries by closing their channel', function (): void {
    // --- Arrange ---
    $channel = Mockery::mock(AMQPChannel::class);
    $first = new AMQPMessage('acknowledge');
    $first->setChannel($channel);
    $first->setDeliveryInfo(1, false, 'orders', '');
    $second = new AMQPMessage('release');
    $second->setChannel($channel);
    $second->setDeliveryInfo(2, false, 'orders', '');
    $channel->expects('basic_ack')->once()->with(1, false);
    $channel->expects('close')->once();
    $driver = rabbitMqDriver(Mockery::mock(Connector::class));
    $acknowledged = false;
    $released = false;

    // --- Act ---
    $driver->acknowledge(
        new Delivery('acknowledge', $first),
        function () use (&$acknowledged): void {
            $acknowledged = true;
        },
        static function (): void {},
    );
    $driver->release(
        new Delivery('release', $second),
        function () use (&$released): void {
            $released = true;
        },
        static function (): void {},
    );

    // --- Assert ---
    expect($acknowledged)->toBeTrue();
    expect($released)->toBeTrue();
});

test('isolates a channel-scoped registration failure without discarding sibling subscriptions', function (): void {
    // --- Arrange ---
    $missingFailure = new AMQPProtocolChannelException(404, 'NOT_FOUND - no queue', [60, 20]);
    $brokenChannel = Mockery::mock(AMQPChannel::class);
    $healthyChannel = Mockery::mock(AMQPChannel::class);
    $native = Mockery::mock(ConsumerConnection::class);
    $connector = Mockery::mock(Connector::class);
    $connector->expects('connectConsumer')->once()->andReturn($native);
    $native->expects('channel')->twice()->andReturn($brokenChannel, $healthyChannel);
    $native->allows('isConnected')->andReturn(true);
    $native->expects('close')->once();

    $brokenChannel->allows('basic_qos');
    $brokenChannel->expects('basic_consume')->once()->andThrow($missingFailure);
    $brokenChannel->allows('is_open')->andReturn(false);

    $healthyChannel->allows('basic_qos');
    $healthyChannel->expects('basic_consume')->once()->andReturn('healthy');

    $driver = rabbitMqDriver($connector);
    $reported = null;

    // --- Act ---
    $driver->receive(
        'missing-orders',
        static function (): void {},
        function (Throwable $exception) use (&$reported): void {
            $reported = $exception;
        },
    );
    $driver->receive('warehouse-orders', static function (): void {}, static function (): void {});
    $driver->close();

    // --- Assert ---
    expect($reported)->toBe($missingFailure);
});

test('treats AMQPChannelClosedException as connection-fatal when the consumer connection is disconnected', function (): void {
    // --- Arrange ---
    $closedFailure = new AMQPChannelClosedException('Channel connection is closed.');
    $channel = Mockery::mock(AMQPChannel::class);
    $native = Mockery::mock(ConsumerConnection::class);
    $connector = Mockery::mock(Connector::class);
    $connector->expects('connectConsumer')->once()->andReturn($native);
    $native->expects('channel')->once()->andReturn($channel);
    $native->allows('isConnected')->andReturn(false);
    $native->expects('close')->once();
    $channel->allows('basic_qos');
    $channel->expects('basic_consume')->once()->andThrow($closedFailure);

    $driver = rabbitMqDriver($connector);
    $failCalled = false;

    // --- Act / Assert ---
    expect(fn () => $driver->receive(
        'order-imports',
        static function (): void {},
        function () use (&$failCalled): void {
            $failCalled = true;
        },
    ))->toThrow(function (ConsumerException $exception) use ($closedFailure): void {
        expect($exception->getPrevious())->toBe($closedFailure);
    });
    expect($failCalled)->toBeFalse();
});

test('closes an open channel on server basic.cancel and isolates only that subscription', function (): void {
    // --- Arrange ---
    $cancelFailure = new AMQPBasicCancelException('ctag-cancelled');
    $cancelledChannel = Mockery::mock(AMQPChannel::class);
    $healthyChannel = Mockery::mock(AMQPChannel::class);
    $native = Mockery::mock(ConsumerConnection::class);
    $connector = Mockery::mock(Connector::class);
    $connector->expects('connectConsumer')->once()->andReturn($native);
    $native->expects('channel')->twice()->andReturn($cancelledChannel, $healthyChannel);
    $native->allows('getReadTimeout')->andReturn(120.0);
    $native->expects('waitForAnyChannel')->once()->andReturn($cancelledChannel);
    $native->expects('close')->once();

    $cancelledChannel->allows('basic_qos');
    $cancelledChannel->allows('basic_consume');
    $cancelledChannel->expects('wait')->once()->with(null, false, 120.0)->andThrow($cancelFailure);
    $cancelledChannel->expects('is_open')->once()->andReturn(true);
    $cancelledChannel->expects('close')->once();

    $healthyChannel->allows('basic_qos');
    $healthyChannel->allows('basic_consume');

    $driver = rabbitMqDriver($connector);
    $reported = null;

    // --- Act ---
    $driver->receive(
        'cancelled-orders',
        static function (): void {},
        function (Throwable $exception) use (&$reported): void {
            $reported = $exception;
        },
    );
    $driver->receive('healthy-orders', static function (): void {}, static function (): void {});
    $driver->waitForConsumerIo();
    $driver->close();

    // --- Assert ---
    expect($reported)->toBe($cancelFailure);
});

test('defers closing a cancelled channel until after an in-flight delivery can be acknowledged', function (): void {
    // --- Arrange ---
    $callback = null;
    $cancelFailure = new AMQPBasicCancelException('ctag-cancelled');
    $channel = Mockery::mock(AMQPChannel::class);
    $native = Mockery::mock(ConsumerConnection::class);
    $connector = Mockery::mock(Connector::class);
    $connector->expects('connectConsumer')->once()->andReturn($native);
    $native->expects('channel')->once()->andReturn($channel);
    $native->allows('getReadTimeout')->andReturn(120.0);
    $native->expects('waitForAnyChannel')->twice()->andReturn($channel, $channel);
    $native->expects('close')->once();

    $channel->allows('basic_qos');
    $channel->expects('basic_consume')
        ->once()
        ->andReturnUsing(function (string $queue, mixed ...$arguments) use (&$callback): string {
            $callback = $arguments[5];

            return $queue;
        });

    $waitCalls = 0;
    $channel->expects('wait')
        ->twice()
        ->with(null, false, 120.0)
        ->andReturnUsing(function () use (&$waitCalls, &$callback, $channel, $cancelFailure): void {
            $waitCalls++;

            if ($waitCalls === 1) {
                assert($callback instanceof Closure);
                $message = new AMQPMessage('in-flight');
                $message->setChannel($channel);
                $message->setDeliveryInfo(1, false, 'orders', '');
                $callback($message);

                return;
            }

            throw $cancelFailure;
        });

    $channelClosed = false;
    $channel->expects('basic_ack')
        ->once()
        ->with(1, false)
        ->andReturnUsing(function () use (&$channelClosed): void {
            expect($channelClosed)->toBeFalse();
        });
    $channel->expects('is_open')->once()->andReturn(true);
    $channel->expects('close')
        ->once()
        ->andReturnUsing(function () use (&$channelClosed): void {
            $channelClosed = true;
        });

    $driver = rabbitMqDriver($connector);
    $delivered = null;
    $acknowledged = false;
    $reported = null;

    // --- Act ---
    $driver->receive('order-imports', function (array $deliveries) use (&$delivered): void {
        $delivered = $deliveries[0];
    }, static function (): void {});
    $driver->waitForConsumerIo();
    $driver->waitForConsumerIo();

    assert($delivered instanceof Delivery);
    $driver->acknowledge($delivered, function () use (&$acknowledged): void {
        $acknowledged = true;
    }, static function (): void {});

    $driver->receive('order-imports', static function (): void {}, function (Throwable $exception) use (&$reported): void {
        $reported = $exception;
    });
    $driver->close();

    // --- Assert ---
    expect($acknowledged)->toBeTrue();
    expect($channelClosed)->toBeTrue();
    expect($reported)->toBe($cancelFailure);
});

test('clears a deferred protocol channel failure when settling the in-flight delivery so the next receive reopens a channel', function (): void {
    // --- Arrange ---
    $callback = null;
    $protocolFailure = new AMQPProtocolChannelException(406, 'PRECONDITION_FAILED', [60, 80]);
    $ackFailure = new AMQPChannelClosedException('Channel connection is closed.');
    $firstChannel = Mockery::mock(AMQPChannel::class);
    $secondChannel = Mockery::mock(AMQPChannel::class);
    $native = Mockery::mock(ConsumerConnection::class);
    $connector = Mockery::mock(Connector::class);
    $connector->expects('connectConsumer')->once()->andReturn($native);
    $native->expects('channel')->twice()->andReturn($firstChannel, $secondChannel);
    $native->allows('isConnected')->andReturn(true);
    $native->allows('getReadTimeout')->andReturn(120.0);
    $native->expects('waitForAnyChannel')->twice()->andReturn($firstChannel, $firstChannel);
    $native->expects('close')->once();

    $firstChannel->allows('basic_qos');
    $firstChannel->expects('basic_consume')
        ->once()
        ->andReturnUsing(function (string $queue, mixed ...$arguments) use (&$callback): string {
            $callback = $arguments[5];

            return $queue;
        });

    $waitCalls = 0;
    $firstChannel->expects('wait')
        ->twice()
        ->with(null, false, 120.0)
        ->andReturnUsing(function () use (&$waitCalls, &$callback, $firstChannel, $protocolFailure): void {
            $waitCalls++;

            if ($waitCalls === 1) {
                assert($callback instanceof Closure);
                $message = new AMQPMessage('in-flight');
                $message->setChannel($firstChannel);
                $message->setDeliveryInfo(1, false, 'orders', '');
                $callback($message);

                return;
            }

            throw $protocolFailure;
        });
    $firstChannel->expects('basic_ack')->once()->with(1, false)->andThrow($ackFailure);

    $secondChannel->expects('basic_qos')->once()->with(0, 10, false);
    $secondChannel->expects('basic_consume')->once()->andReturn('reopened');

    $driver = rabbitMqDriver($connector);
    $delivered = null;
    $ackReported = null;
    $receiveReported = null;

    // --- Act ---
    $driver->receive('order-imports', function (array $deliveries) use (&$delivered): void {
        $delivered = $deliveries[0];
    }, static function (): void {});
    $driver->waitForConsumerIo();
    $driver->waitForConsumerIo();

    assert($delivered instanceof Delivery);
    $driver->acknowledge(
        $delivered,
        static function (): void {},
        function (Throwable $exception) use (&$ackReported): void {
            $ackReported = $exception;
        },
    );

    $driver->receive(
        'order-imports',
        static function (): void {},
        function (Throwable $exception) use (&$receiveReported): void {
            $receiveReported = $exception;
        },
    );
    $driver->close();

    // --- Assert ---
    expect($ackReported)->toBe($ackFailure);
    expect($receiveReported)->toBeNull();
});

test('isolates channel-scoped settlement failures while the consumer connection stays connected', function (): void {
    // --- Arrange ---
    $ackFailure = new AMQPChannelClosedException('Channel closed.');
    $releaseFailure = new AMQPProtocolChannelException(406, 'PRECONDITION_FAILED', [60, 80]);
    $firstChannel = Mockery::mock(AMQPChannel::class);
    $secondChannel = Mockery::mock(AMQPChannel::class);
    $native = Mockery::mock(ConsumerConnection::class);
    $connector = Mockery::mock(Connector::class);
    $connector->expects('connectConsumer')->once()->andReturn($native);
    $native->expects('channel')->twice()->andReturn($firstChannel, $secondChannel);
    $native->allows('isConnected')->andReturn(true);
    $native->expects('close')->once();

    $firstChannel->allows('basic_qos');
    $firstChannel->allows('basic_consume');
    $firstChannel->expects('basic_ack')->once()->andThrow($ackFailure);

    $secondChannel->allows('basic_qos');
    $secondChannel->allows('basic_consume');
    $secondChannel->expects('close')->once()->andThrow($releaseFailure);

    $first = new AMQPMessage('acknowledge');
    $first->setChannel($firstChannel);
    $first->setDeliveryInfo(1, false, 'orders', '');
    $second = new AMQPMessage('release');
    $second->setChannel($secondChannel);
    $second->setDeliveryInfo(2, false, 'orders', '');

    $driver = rabbitMqDriver($connector);
    $driver->receive('first-orders', static function (): void {}, static function (): void {});
    $driver->receive('second-orders', static function (): void {}, static function (): void {});
    $reported = [];

    // --- Act ---
    $driver->acknowledge(
        new Delivery('acknowledge', $first),
        static function (): void {},
        function (Throwable $exception) use (&$reported): void {
            $reported['ack'] = $exception;
        },
    );
    $driver->release(
        new Delivery('release', $second),
        static function (): void {},
        function (Throwable $exception) use (&$reported): void {
            $reported['release'] = $exception;
        },
    );
    $driver->close();

    // --- Assert ---
    expect($reported)->toBe([
        'ack' => $ackFailure,
        'release' => $releaseFailure,
    ]);
});

test('polls the shared consumer connection even when all subscription channels are closed', function (): void {
    // --- Arrange ---
    $missingFailure = new AMQPProtocolChannelException(404, 'NOT_FOUND', [60, 20]);
    $channel = Mockery::mock(AMQPChannel::class);
    $native = Mockery::mock(ConsumerConnection::class);
    $connector = Mockery::mock(Connector::class);
    $connector->expects('connectConsumer')->once()->andReturn($native);
    $native->expects('channel')->once()->andReturn($channel);
    $native->allows('isConnected')->andReturn(true);
    $native->expects('waitForAnyChannel')->once()->with(0.05)->andReturnNull();
    $native->expects('close')->once();
    $channel->allows('basic_qos');
    $channel->expects('basic_consume')->once()->andThrow($missingFailure);
    $channel->allows('is_open')->andReturn(false);

    $driver = rabbitMqDriver($connector, idleWaitMilliseconds: 50);
    $driver->receive('missing-orders', static function (): void {}, static function (): void {});

    // --- Act ---
    $driver->waitForConsumerIo();
    $driver->close();
});

test('propagates receive callback exceptions without discarding the shared RabbitMQ connection', function (): void {
    // --- Arrange ---
    $callback = null;
    $channel = Mockery::mock(AMQPChannel::class);
    $native = Mockery::mock(ConsumerConnection::class);
    $connector = Mockery::mock(Connector::class);
    $connector->expects('connectConsumer')->once()->andReturn($native);
    $native->expects('channel')->once()->andReturn($channel);
    $native->allows('getReadTimeout')->andReturn(120.0);
    $native->expects('waitForAnyChannel')->once()->andReturn($channel);
    $native->shouldNotReceive('close');
    $channel->allows('basic_qos');
    $channel->expects('basic_consume')
        ->once()
        ->andReturnUsing(function (string $queue, mixed ...$arguments) use (&$callback): string {
            $callback = $arguments[5];

            return $queue;
        });
    $channel->expects('wait')->once()->with(null, false, 120.0)->andReturnUsing(
        function () use (&$callback, $channel): void {
            assert($callback instanceof Closure);
            $message = new AMQPMessage('incoming');
            $message->setChannel($channel);
            $message->setDeliveryInfo(1, false, 'orders', '');
            $callback($message);
        },
    );

    $driver = rabbitMqDriver($connector);
    $driver->receive(
        'order-imports',
        static function (): never {
            throw new RuntimeException('Receive callback exploded.');
        },
        static function (): void {},
    );

    // --- Act / Assert ---
    expect(fn () => $driver->waitForConsumerIo())
        ->toThrow(RuntimeException::class, 'Receive callback exploded.');
});

test('escalates an I/O failure while closing a server-cancelled channel as connection-fatal', function (): void {
    // --- Arrange ---
    $cancelFailure = new AMQPBasicCancelException('ctag-cancelled');
    $closeTimeout = new AMQPTimeoutException('Timed out waiting for channel.close_ok.');
    $channel = Mockery::mock(AMQPChannel::class);
    $native = Mockery::mock(ConsumerConnection::class);
    $connector = Mockery::mock(Connector::class);
    $connector->expects('connectConsumer')->once()->andReturn($native);
    $native->expects('channel')->once()->andReturn($channel);
    $native->allows('getReadTimeout')->andReturn(120.0);
    $native->expects('waitForAnyChannel')->once()->andReturn($channel);
    $native->expects('close')->once();
    $channel->allows('basic_qos');
    $channel->allows('basic_consume');
    $channel->expects('wait')->once()->with(null, false, 120.0)->andThrow($cancelFailure);
    $channel->expects('is_open')->once()->andReturn(true);
    $channel->expects('close')->once()->andThrow($closeTimeout);

    $driver = rabbitMqDriver($connector);
    $failCalled = false;
    $driver->receive('order-imports', static function (): void {}, function () use (&$failCalled): void {
        $failCalled = true;
    });

    // --- Act / Assert ---
    expect(fn () => $driver->waitForConsumerIo())
        ->toThrow(function (ConsumerException $exception) use ($closeTimeout): void {
            expect($exception->getPrevious())->toBe($closeTimeout);
        });
    expect($failCalled)->toBeFalse();
});

test('waits without connecting when waitForConsumerIo runs before any consumer connection exists', function (): void {
    // --- Arrange ---
    $connector = Mockery::mock(Connector::class);
    $connector->shouldNotReceive('connect');
    $connector->shouldNotReceive('connectConsumer');
    $driver = rabbitMqDriver($connector, idleWaitMilliseconds: 1);

    // --- Act ---
    $driver->waitForConsumerIo();
});

test('reports a shared RabbitMQ reactor failure and discards the connection', function (): void {
    // --- Arrange ---
    $failure = new AMQPHeartbeatMissedException('Missed server heartbeat.');
    $channel = Mockery::mock(AMQPChannel::class);
    $native = Mockery::mock(ConsumerConnection::class);
    $connector = Mockery::mock(Connector::class);
    $connector->expects('connectConsumer')->once()->andReturn($native);
    $native->expects('channel')->once()->andReturn($channel);
    $native->expects('waitForAnyChannel')->once()->andThrow($failure);
    $native->expects('close')->once();
    $channel->allows('basic_qos');
    $channel->allows('basic_consume');
    $driver = rabbitMqDriver($connector);
    $driver->receive('order-imports', static function (): void {}, static function (): void {});

    // --- Act / Assert ---
    expect(fn () => $driver->waitForConsumerIo())
        ->toThrow(function (ConsumerException $exception) use ($failure): void {
            expect($exception->getPrevious())->toBe($failure);
        });
});

test('discards the shared connection and wraps receipt settlement errors in ConsumerException', function (): void {
    // --- Arrange ---
    $ackFailure = new AMQPIOException('Broken pipe during ack.');
    $closeFailure = new AMQPIOException('Broken pipe during channel close.');
    $channel = Mockery::mock(AMQPChannel::class);
    $native = Mockery::mock(ConsumerConnection::class);
    $connector = Mockery::mock(Connector::class);
    $connector->expects('connectConsumer')->twice()->andReturn($native);
    $native->expects('channel')->twice()->andReturn($channel);
    $native->expects('close')->twice();
    $channel->allows('basic_qos');
    $channel->allows('basic_consume');
    $channel->expects('basic_ack')->once()->andThrow($ackFailure);
    $channel->expects('close')->once()->andThrow($closeFailure);

    $first = new AMQPMessage('acknowledge');
    $first->setChannel($channel);
    $first->setDeliveryInfo(1, false, 'orders', '');
    $second = new AMQPMessage('release');
    $second->setChannel($channel);
    $second->setDeliveryInfo(2, false, 'orders', '');

    $driver = rabbitMqDriver($connector);
    $driver->receive('order-imports', static function (): void {}, static function (): void {});

    // --- Act & Assert ---
    expect(fn () => $driver->acknowledge(
        new Delivery('acknowledge', $first),
        static function (): void {},
        static function (): void {},
    ))->toThrow(function (ConsumerException $exception) use ($ackFailure): void {
        expect($exception->getPrevious())->toBe($ackFailure);
    });

    $driver->receive('order-imports', static function (): void {}, static function (): void {});

    expect(fn () => $driver->release(
        new Delivery('release', $second),
        static function (): void {},
        static function (): void {},
    ))->toThrow(function (ConsumerException $exception) use ($closeFailure): void {
        expect($exception->getPrevious())->toBe($closeFailure);
    });
});

test('propagates settlement callback exceptions without discarding the shared RabbitMQ connection', function (): void {
    // --- Arrange ---
    $channel = Mockery::mock(AMQPChannel::class);
    $native = Mockery::mock(ConsumerConnection::class);
    $connector = Mockery::mock(Connector::class);
    $connector->expects('connectConsumer')->once()->andReturn($native);
    $native->expects('channel')->once()->andReturn($channel);
    $native->shouldNotReceive('close');
    $channel->allows('basic_qos');
    $channel->allows('basic_consume');
    $channel->expects('basic_ack')->once();

    $message = new AMQPMessage('acknowledge');
    $message->setChannel($channel);
    $message->setDeliveryInfo(1, false, 'orders', '');

    $driver = rabbitMqDriver($connector);
    $driver->receive('order-imports', static function (): void {}, static function (): void {});
    $callbackFailure = new RuntimeException('Callback exploded.');

    // --- Act & Assert ---
    expect(fn () => $driver->acknowledge(
        new Delivery('acknowledge', $message),
        static function () use ($callbackFailure): never {
            throw $callbackFailure;
        },
        static function (): void {},
    ))->toThrow(RuntimeException::class, 'Callback exploded.');
});

test('keeps the active consumer connection and settlement intact when a publish fails', function (): void {
    // --- Arrange ---
    $consumerCallback = null;
    $consumerClosed = false;
    $publisherClosed = false;

    $consumerChannel = Mockery::mock(AMQPChannel::class);
    $consumerConnection = Mockery::mock(ConsumerConnection::class);
    $publisherChannel = Mockery::mock(AMQPChannel::class);
    $publisherConnection = Mockery::mock(AbstractConnection::class);
    $connector = Mockery::mock(Connector::class);

    $connector->expects('connectConsumer')->once()->andReturn($consumerConnection);
    $connector->expects('connect')->once()->andReturn($publisherConnection);

    $consumerConnection->expects('channel')->once()->andReturn($consumerChannel);
    $consumerConnection->allows('getReadTimeout')->andReturn(120.0);
    $consumerConnection->expects('waitForAnyChannel')->once()->andReturn($consumerChannel);
    $consumerConnection->expects('close')
        ->once()
        ->andReturnUsing(function () use (&$consumerClosed): void {
            $consumerClosed = true;
        });
    $consumerChannel->expects('basic_qos')->once()->with(0, 10, false);
    $consumerChannel->expects('basic_consume')
        ->once()
        ->andReturnUsing(function (string $queue, mixed ...$arguments) use (&$consumerCallback): string {
            $consumerCallback = $arguments[5];

            return $queue;
        });
    $consumerChannel->expects('wait')->once()->with(null, false, 120.0)->andReturnUsing(
        function () use (&$consumerCallback, $consumerChannel): void {
            assert($consumerCallback instanceof Closure);

            $message = new AMQPMessage('incoming');
            $message->setChannel($consumerChannel);
            $message->setDeliveryInfo(7, false, 'orders', '');
            $consumerCallback($message);
        },
    );
    $consumerChannel->expects('basic_ack')->once()->with(7, false);

    $publisherConnection->expects('channel')->once()->andReturn($publisherChannel);
    $publisherConnection->expects('close')
        ->once()
        ->andReturnUsing(function () use (&$publisherClosed): void {
            $publisherClosed = true;
        });
    $publisherChannel->expects('confirm_select')->once();
    $publisherChannel->expects('set_nack_handler')->once();
    $publisherChannel->expects('basic_publish')->once();
    $publisherChannel->expects('wait_for_pending_acks')
        ->once()
        ->andThrow(new AMQPProtocolChannelException(404, 'Exchange not found.', [60, 40]));

    $driver = rabbitMqDriver($connector);
    $delivered = null;
    $driver->receive('order-imports', function (array $deliveries) use (&$delivered): void {
        $delivered = $deliveries[0];
    }, static function (): void {});
    $driver->waitForConsumerIo();

    // --- Act ---
    $caught = null;

    try {
        $driver->publish('missing-topic', rabbitMqMessageBody(), []);
    } catch (PublicationException $exception) {
        $caught = $exception;
    }

    $consumerClosedAfterPublishFailure = $consumerClosed;
    $publisherClosedAfterPublishFailure = $publisherClosed;
    $acknowledged = false;

    assert($delivered instanceof Delivery);
    $driver->acknowledge($delivered, function () use (&$acknowledged): void {
        $acknowledged = true;
    }, static function (): void {});
    $driver->receive('order-imports', static function (): void {}, static function (): void {});
    $driver->close();

    // --- Assert ---
    expect($caught)->toBeInstanceOf(PublicationException::class);
    expect($caught?->outcome)->toBe(PublicationOutcome::Rejected);
    expect($publisherClosedAfterPublishFailure)->toBeTrue();
    expect($consumerClosedAfterPublishFailure)->toBeFalse();
    expect($acknowledged)->toBeTrue();
    expect($consumerClosed)->toBeTrue();
});

test('closes both publisher and consumer connections when both were opened', function (): void {
    $publisherChannel = Mockery::mock(AMQPChannel::class);
    $publisherConnection = Mockery::mock(AbstractConnection::class);
    $consumerChannel = Mockery::mock(AMQPChannel::class);
    $consumerConnection = Mockery::mock(ConsumerConnection::class);
    $connector = Mockery::mock(Connector::class);

    $connector->expects('connect')->once()->andReturn($publisherConnection);
    $connector->expects('connectConsumer')->once()->andReturn($consumerConnection);

    $publisherConnection->expects('channel')->once()->andReturn($publisherChannel);
    $publisherConnection->expects('close')
        ->once()
        ->andThrow(new RuntimeException('Publisher close failed.'));
    $publisherChannel->allows('confirm_select');
    $publisherChannel->allows('set_nack_handler');
    $publisherChannel->allows('basic_publish');
    $publisherChannel->allows('wait_for_pending_acks');

    $consumerConnection->expects('channel')->once()->andReturn($consumerChannel);
    $consumerConnection->expects('close')->once();
    $consumerChannel->allows('basic_qos');
    $consumerChannel->allows('basic_consume');

    $driver = rabbitMqDriver($connector);
    $driver->publish('orders', rabbitMqMessageBody(), []);
    $driver->receive('order-imports', static function (): void {}, static function (): void {});
    $driver->close();
});

test('completes pending receives as empty on an idle wait without re-subscribing', function (): void {
    // --- Arrange ---
    $callback = null;
    $channel = Mockery::mock(AMQPChannel::class);
    $native = Mockery::mock(ConsumerConnection::class);
    $connector = Mockery::mock(Connector::class);
    $connector->expects('connectConsumer')->once()->andReturn($native);
    $native->expects('channel')->once()->andReturn($channel);
    $native->allows('getReadTimeout')->andReturn(120.0);
    $native->expects('waitForAnyChannel')->twice()->andReturn(null, $channel);
    $native->expects('close')->once();

    $channel->expects('basic_qos')->once()->with(0, 10, false);
    $channel->expects('basic_consume')
        ->once()
        ->andReturnUsing(function (string $queue, mixed ...$arguments) use (&$callback): string {
            $callback = $arguments[5];

            return $queue;
        });
    $channel->expects('wait')
        ->once()
        ->with(null, false, 120.0)
        ->andReturnUsing(function () use (&$callback, $channel): void {
            assert($callback instanceof Closure);
            $message = new AMQPMessage(rabbitMqMessageBody('after-idle'));
            $message->setChannel($channel);
            $message->setDeliveryInfo(1, false, 'orders', '');
            $callback($message);
        });

    $driver = rabbitMqDriver($connector);
    $batches = [];

    // --- Act ---
    $driver->receive('order-imports', function (array $deliveries) use (&$batches): void {
        $batches[] = $deliveries;
    }, static function (): void {});
    $driver->waitForConsumerIo();

    $driver->receive('order-imports', function (array $deliveries) use (&$batches): void {
        $batches[] = $deliveries;
    }, static function (): void {});
    $driver->waitForConsumerIo();
    $driver->close();

    // --- Assert ---
    expect($batches)->toHaveCount(2);
    expect($batches[0])->toBe([]);
    expect($batches[1])->toHaveCount(1);
    expect($batches[1][0]->body)->toContain('after-idle');
});

test('logs recovery through SubscriptionConsumer after sixty quiet seconds on RabbitMQ', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'sync');
    RecordingMessageHandler::reset();
    Log::spy();
    $reportedFailures = [];
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldReceive('report')->andReturnUsing(
        static function (Throwable $exception) use (&$reportedFailures): void {
            $reportedFailures[] = $exception;
        },
    );
    app()->instance(ExceptionHandler::class, $exceptions);

    $missingFailure = new AMQPProtocolChannelException(404, 'NOT_FOUND - no queue', [60, 20]);
    $callback = null;
    $brokenChannel = Mockery::mock(AMQPChannel::class);
    $healthyChannel = Mockery::mock(AMQPChannel::class);
    $native = Mockery::mock(ConsumerConnection::class);
    $connector = Mockery::mock(Connector::class);
    $connector->expects('connectConsumer')->once()->andReturn($native);
    $native->expects('channel')->twice()->andReturn($brokenChannel, $healthyChannel);
    $native->allows('isConnected')->andReturn(true);
    $native->allows('getReadTimeout')->andReturn(120.0);
    $native->expects('close')->once();

    $brokenChannel->allows('basic_qos');
    $brokenChannel->expects('basic_consume')->once()->andThrow($missingFailure);
    $brokenChannel->allows('is_open')->andReturn(false);

    $healthyChannel->allows('basic_qos');
    $healthyChannel->expects('basic_consume')
        ->once()
        ->andReturnUsing(function (string $queue, mixed ...$arguments) use (&$callback): string {
            $callback = $arguments[5];

            return $queue;
        });
    $healthyChannel->expects('basic_ack')->once()->with(1, false);

    $driver = rabbitMqDriver($connector);
    Spoolrail::extend(
        'rabbitmq-quiet-test',
        static fn (Application $_app, array $_config, string $_connection): RabbitMqDriver => $driver,
    );
    config()->set('spoolrail.connections.rabbitmq-quiet-test', ['driver' => 'rabbitmq-quiet-test']);
    Spoolrail::subscribe('orders', 'order-imports', RecordingMessageHandler::class)
        ->onConnection('rabbitmq-quiet-test');

    $consumer = app()->make(ClockedRabbitMqSubscriptionConsumer::class);
    $consumer->clock = 0.0;
    $waitTick = 0;
    $native->expects('waitForAnyChannel')
        ->times(4)
        ->andReturnUsing(function () use (&$waitTick, $consumer, $healthyChannel): ?AMQPChannel {
            $waitTick++;

            if ($waitTick === 1) {
                $consumer->clock = 1.0;

                return null;
            }

            if ($waitTick === 2) {
                return null;
            }

            if ($waitTick === 3) {
                $consumer->clock = 61.0;

                return null;
            }

            return $healthyChannel;
        });
    $healthyChannel->expects('wait')
        ->once()
        ->with(null, false, 120.0)
        ->andReturnUsing(function () use (&$callback, $healthyChannel): void {
            assert($callback instanceof Closure);
            $message = new AMQPMessage(rabbitMqMessageBody('quiet-recovered'));
            $message->setChannel($healthyChannel);
            $message->setDeliveryInfo(1, false, 'orders', '');
            $callback($message);
        });
    Event::listen(JobProcessed::class, $consumer->stop(...));

    // --- Act ---
    $consumer->consume(['order-imports']);

    // --- Assert ---
    expect($reportedFailures)->toHaveCount(1);
    Log::shouldHaveReceived('notice')
        ->with('Spoolrail subscription recovered.', ['subscription' => 'order-imports'])
        ->once();
    expect(RecordingMessageHandler::$messages)->toHaveCount(1);
});

function rabbitMqDriver(
    Connector $connector,
    int $publisherConfirmTimeout = 60,
    int $prefetch = 10,
    int $idleWaitMilliseconds = 100,
): RabbitMqDriver {
    $config = [
        'publisher_confirm_timeout' => $publisherConfirmTimeout,
        'prefetch' => $prefetch,
    ];

    return new RabbitMqDriver(
        new ConnectionConfig('rabbitmq', $config),
        $connector,
        Mockery::mock(CanManageTopology::class),
        app(OwnershipPrefix::class),
        $idleWaitMilliseconds,
    );
}

function rabbitMqMessageBody(string $reference = 'A-42'): string
{
    return json_encode([
        'id' => '01890a5d-ac96-774b-bcd0-48f622f3e798',
        'type' => 'order.created',
        'payload' => ['reference' => $reference],
        'published_at' => '2026-07-15T14:23:08.417Z',
    ], JSON_THROW_ON_ERROR);
}

class ClockedRabbitMqSubscriptionConsumer extends SubscriptionConsumer
{
    public float $clock = 0.0;

    #[Override]
    protected function now(): float
    {
        return $this->clock;
    }
}
