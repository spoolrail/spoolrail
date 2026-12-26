<?php

declare(strict_types=1);

use Carbon\CarbonImmutable;
use Illuminate\Cache\ArrayLock;
use Illuminate\Cache\ArrayStore;
use Illuminate\Cache\RateLimiter;
use Illuminate\Contracts\Cache\Repository;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Contracts\Foundation\Application;
use Illuminate\Contracts\Queue\Factory as QueueFactory;
use Illuminate\Contracts\Queue\Queue;
use Illuminate\Queue\Events\JobProcessed;
use Illuminate\Support\Facades\Cache;
use Illuminate\Support\Facades\Event;
use Illuminate\Support\Facades\Log;
use Spoolrail\Spoolrail\Contracts\CanBatchSettlement;
use Spoolrail\Spoolrail\Contracts\CanClose;
use Spoolrail\Spoolrail\Contracts\CanManageTopology;
use Spoolrail\Spoolrail\Contracts\CanWaitForConsumerIo;
use Spoolrail\Spoolrail\Contracts\Driver;
use Spoolrail\Spoolrail\Delivery;
use Spoolrail\Spoolrail\Events\MessageQueued;
use Spoolrail\Spoolrail\Events\MessageQueueing;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Spoolrail\Spoolrail\Exceptions\InvalidMessageException;
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\Message;
use Spoolrail\Spoolrail\MessageEnvelope;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionConsumer;
use Spoolrail\Spoolrail\Tests\Concerns\RecordsConsumerFailures;
use Spoolrail\Spoolrail\Tests\Fixtures\RecordingMessageHandler;
use Spoolrail\Spoolrail\TransportContext;

uses(RecordsConsumerFailures::class);

beforeEach(function (): void {
    config()->set('queue.default', 'sync');
    config()->set('spoolrail.connections.runtime', ['driver' => 'runtime']);
    RecordingMessageHandler::reset();
});

test('overlaps receives and schedules one delivery per ready lane turn', function (): void {
    // --- Arrange ---
    $driver = new RuntimeDriver;
    $driver->batches = [
        'warehouse-orders' => [[
            runtimeDelivery('warehouse-1'),
            runtimeDelivery('warehouse-2'),
        ]],
        'billing-orders' => [[
            runtimeDelivery('billing-1'),
            runtimeDelivery('billing-2'),
        ]],
    ];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, static function () use ($consumer): void {
        if (count(RecordingMessageHandler::$messages) === 4) {
            $consumer->stop();
        }
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    expect($driver->maximumPendingReceives)->toBe(2);
    expect(array_map(
        static fn (Message $message): string => $message->payload['reference'],
        RecordingMessageHandler::$messages,
    ))->toBe([
        'warehouse-1',
        'billing-1',
        'warehouse-2',
        'billing-2',
    ]);
    expect($driver->acknowledged)->toBe([
        'warehouse-1',
        'billing-1',
        'warehouse-2',
        'billing-2',
    ]);
});

test("releases a failed lane's batch while a healthy sibling continues", function (): void {
    // --- Arrange ---
    $driver = new RuntimeDriver;
    $driver->batches = [
        'warehouse-orders' => [[
            new Delivery('{}', 'warehouse-invalid'),
            runtimeDelivery('warehouse-tail'),
        ]],
        'billing-orders' => [[
            runtimeDelivery('billing-1'),
            runtimeDelivery('billing-2'),
        ]],
    ];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, static function () use ($consumer): void {
        if (count(RecordingMessageHandler::$messages) === 2) {
            $consumer->stop();
        }
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    expect(array_map(
        static fn (Message $message): string => $message->payload['reference'],
        RecordingMessageHandler::$messages,
    ))->toBe(['billing-1', 'billing-2']);
    expect($driver->released)->toBe(['warehouse-invalid', 'warehouse-tail']);
    expect($driver->acknowledged)->toBe(['billing-1', 'billing-2']);
    expect($this->consumerFailures)->toHaveCount(1);
    expect($this->consumerFailures[0]->getPrevious())
        ->toBeInstanceOf(InvalidMessageException::class);
});

test('discards corrupt JSON and scalar envelopes before continuing the batch', function (): void {
    // --- Arrange ---
    $driver = new RuntimeDriver;
    $invalidEncoding = str_replace('encoding-example', "\xFF", runtimeDelivery('encoding-example')->body);
    $driver->batches['warehouse-orders'] = [[
        new Delivery('{broken', 'corrupt', transportMessageId: 'transport-corrupt'),
        new Delivery('null', 'scalar', transportMessageId: 'transport-scalar'),
        new Delivery($invalidEncoding, 'invalid-encoding'),
        runtimeDelivery('warehouse-tail'),
    ]];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::discardInvalidMessagesWhen(static function (): bool {
        throw new LogicException('The policy must only receive unsupported arrays.');
    });
    $errors = [];
    Log::partialMock()->shouldReceive('error')->times(2)->andReturnUsing(
        static function (string $message, array $context) use ($driver, &$errors): void {
            $errors[] = [$message, $context, $driver->acknowledged];
        },
    );

    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, $consumer->stop(...));

    // --- Act ---
    $consumer->consume(['warehouse-orders']);

    // --- Assert ---
    expect($driver->acknowledged)->toBe(['corrupt', 'scalar', 'invalid-encoding', 'warehouse-tail']);
    expect($driver->released)->toBe([]);
    expect(RecordingMessageHandler::$messages)->toHaveCount(1);
    expect(RecordingMessageHandler::$messages[0]->payload['reference'])->toBe('warehouse-tail');
    expect($errors[0][0])->toBe('Spoolrail discarded an invalid message classified as non-retryable.');
    expect($errors[0][1])->toMatchArray([
        'subscription' => 'warehouse-orders',
        'transport_message_id' => 'transport-corrupt',
        'body_fingerprint' => hash('sha256', '{broken'),
    ]);
    expect($errors[0][1]['reason'])->toBeString()->not->toBeEmpty();
    expect($errors[0][1])->not->toHaveKeys(['body', 'receipt']);
    expect($errors[0][2])->toBe(['corrupt']);
    expect($errors[1][2])->toBe(['corrupt', 'scalar']);
    expect($this->consumerFailures)->toBe([]);
});

test('discards an unsupported envelope only on the subscription selected by its policy', function (): void {
    // --- Arrange ---
    Log::spy();
    $body = '{"schema":"legacy","payload":{"reference":"old"}}';
    $driver = new RuntimeDriver;
    $driver->batches = [
        'warehouse-orders' => [[
            new Delivery($body, 'warehouse-invalid', headers: ['source' => 'legacy'], transportMessageId: 'legacy-1'),
            runtimeDelivery('warehouse-tail'),
        ]],
        'billing-orders' => [[
            new Delivery($body, 'billing-invalid'),
            runtimeDelivery('billing-tail'),
        ]],
    ];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    $decisions = [];
    Spoolrail::discardInvalidMessagesWhen(static function (array $envelope, TransportContext $transport) use (&$decisions): bool {
        $decisions[] = [$envelope, $transport];

        return $transport->subscription === 'warehouse-orders';
    });

    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, $consumer->stop(...));

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    Log::shouldNotHaveReceived('error');
    expect($driver->acknowledged)->toBe(['warehouse-invalid', 'warehouse-tail']);
    expect($driver->released)->toBe(['billing-invalid', 'billing-tail']);
    expect($decisions)->toHaveCount(2);
    expect($decisions[0][0])->toBe(['schema' => 'legacy', 'payload' => ['reference' => 'old']]);
    expect($decisions[0][1])->toEqual(new TransportContext(
        driver: 'runtime',
        connectionName: 'runtime',
        topic: 'orders',
        subscription: 'warehouse-orders',
        headers: ['source' => 'legacy'],
        transportMessageId: 'legacy-1',
    ));
    expect(RecordingMessageHandler::$messages)->toHaveCount(1);
    expect(RecordingMessageHandler::$messages[0]->payload['reference'])->toBe('warehouse-tail');
});

test('evaluates multiple invalid envelope policies and discards when any returns true', function (): void {
    // --- Arrange ---
    Log::spy();
    $body = '{"schema":"legacy","payload":{"reference":"old"}}';
    $driver = new RuntimeDriver;
    $driver->batches = [
        'warehouse-orders' => [[
            new Delivery($body, 'warehouse-invalid'),
            runtimeDelivery('warehouse-tail'),
        ]],
        'billing-orders' => [[
            new Delivery($body, 'billing-invalid'),
            runtimeDelivery('billing-tail'),
        ]],
        'analytics-orders' => [[
            new Delivery($body, 'analytics-invalid'),
            runtimeDelivery('analytics-tail'),
        ]],
    ];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'analytics-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    $evaluatedByFirst = [];
    $evaluatedBySecond = [];
    Spoolrail::discardInvalidMessagesWhen(static function (array $envelope, TransportContext $transport) use (&$evaluatedByFirst): bool {
        $evaluatedByFirst[] = $transport->subscription;

        return $transport->subscription === 'warehouse-orders';
    });
    Spoolrail::discardInvalidMessagesWhen(static function (array $envelope, TransportContext $transport) use (&$evaluatedBySecond): bool {
        $evaluatedBySecond[] = $transport->subscription;

        return $transport->subscription === 'billing-orders';
    });

    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, static function () use ($consumer): void {
        $lastMessage = RecordingMessageHandler::$messages[array_key_last(RecordingMessageHandler::$messages)] ?? null;

        if ($lastMessage?->payload['reference'] === 'billing-tail') {
            $consumer->stop();
        }
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders', 'analytics-orders']);

    // --- Assert ---
    Log::shouldNotHaveReceived('error');
    expect($driver->acknowledged)->toBe([
        'warehouse-invalid',
        'billing-invalid',
        'warehouse-tail',
        'billing-tail',
    ]);
    expect($driver->released)->toBe(['analytics-invalid', 'analytics-tail']);
    expect($evaluatedByFirst)->toBe(['warehouse-orders', 'billing-orders', 'analytics-orders']);
    expect($evaluatedBySecond)->toBe(['billing-orders', 'analytics-orders']);
    expect($this->consumerFailures)->toHaveCount(1);
    expect(array_map(
        static fn (Message $message): mixed => $message->payload['reference'],
        RecordingMessageHandler::$messages,
    ))->toBe(['warehouse-tail', 'billing-tail']);
});

test('keeps JSON array deliveries retryable with an object error unless discarded by policy', function (): void {
    // --- Arrange ---
    Log::spy();
    $driver = new RuntimeDriver;
    $driver->batches = [
        'warehouse-orders' => [[
            new Delivery('[1, 2, 3]', 'warehouse-array', headers: ['source' => 'legacy'], transportMessageId: 'array-1'),
            runtimeDelivery('warehouse-tail'),
        ]],
        'billing-orders' => [[
            new Delivery('[]', 'billing-array'),
            runtimeDelivery('billing-tail'),
        ]],
    ];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    $decisions = [];
    Spoolrail::discardInvalidMessagesWhen(static function (array $envelope, TransportContext $transport) use (&$decisions): bool {
        $decisions[] = [$envelope, $transport];

        return $transport->subscription === 'warehouse-orders';
    });

    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, $consumer->stop(...));

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    Log::shouldNotHaveReceived('error');
    expect($driver->acknowledged)->toBe(['warehouse-array', 'warehouse-tail']);
    expect($driver->released)->toBe(['billing-array', 'billing-tail']);
    expect($decisions)->toHaveCount(2);
    expect($decisions[0][0])->toBe([1, 2, 3]);
    expect($decisions[0][1])->toEqual(new TransportContext(
        driver: 'runtime',
        connectionName: 'runtime',
        topic: 'orders',
        subscription: 'warehouse-orders',
        headers: ['source' => 'legacy'],
        transportMessageId: 'array-1',
    ));
    expect($decisions[1][0])->toBe([]);
    expect($this->consumerFailures)->toHaveCount(1);
    expect($this->consumerFailures[0]->getPrevious())
        ->toBeInstanceOf(InvalidMessageException::class)
        ->and($this->consumerFailures[0]->getPrevious()?->getMessage())
        ->toBe('The message envelope must be a JSON object.');
    expect(RecordingMessageHandler::$messages)->toHaveCount(1);
    expect(RecordingMessageHandler::$messages[0]->payload['reference'])->toBe('warehouse-tail');
});

test('keeps non-object payload deliveries retryable unless discarded by policy', function (): void {
    // --- Arrange ---
    Log::spy();
    $body = '{"id":"01890a5d-ac96-774b-bcd0-48f622f3e798","type":"order.created","payload":[],"published_at":"2026-07-15T14:23:08.417Z"}';
    $driver = new RuntimeDriver;
    $driver->batches = [
        'warehouse-orders' => [[
            new Delivery($body, 'warehouse-array-payload', transportMessageId: 'array-payload-1'),
            runtimeDelivery('warehouse-tail'),
        ]],
        'billing-orders' => [[
            new Delivery($body, 'billing-array-payload'),
            runtimeDelivery('billing-tail'),
        ]],
    ];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    $decisions = [];
    Spoolrail::discardInvalidMessagesWhen(static function (array $envelope, TransportContext $transport) use (&$decisions): bool {
        $decisions[] = [$envelope, $transport->subscription];

        return $transport->subscription === 'warehouse-orders';
    });

    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, $consumer->stop(...));

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    Log::shouldNotHaveReceived('error');
    expect($driver->acknowledged)->toBe(['warehouse-array-payload', 'warehouse-tail']);
    expect($driver->released)->toBe(['billing-array-payload', 'billing-tail']);
    expect($decisions)->toBe([
        [[
            'id' => '01890a5d-ac96-774b-bcd0-48f622f3e798',
            'type' => 'order.created',
            'payload' => [],
            'published_at' => '2026-07-15T14:23:08.417Z',
        ], 'warehouse-orders'],
        [[
            'id' => '01890a5d-ac96-774b-bcd0-48f622f3e798',
            'type' => 'order.created',
            'payload' => [],
            'published_at' => '2026-07-15T14:23:08.417Z',
        ], 'billing-orders'],
    ]);
    expect($this->consumerFailures)->toHaveCount(1);
    expect($this->consumerFailures[0]->getPrevious())
        ->toBeInstanceOf(InvalidMessageException::class)
        ->and($this->consumerFailures[0]->getPrevious()?->getMessage())
        ->toBe('The message envelope must contain a JSON object payload.');
    expect(RecordingMessageHandler::$messages)->toHaveCount(1);
    expect(RecordingMessageHandler::$messages[0]->payload['reference'])->toBe('warehouse-tail');
});

test('reports automatic discards independently for each subscription', function (): void {
    // --- Arrange ---
    $driver = new RuntimeDriver;
    foreach (['warehouse-orders', 'billing-orders'] as $subscription) {
        $driver->batches[$subscription] = [[new Delivery('{broken', $subscription), runtimeDelivery($subscription)]];
        Spoolrail::subscribe('orders', $subscription, RecordingMessageHandler::class)
            ->onConnection('runtime');
    }
    registerRuntimeDriver($driver);
    Log::spy();

    // --- Act ---
    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, static function () use ($consumer): void {
        if (count(RecordingMessageHandler::$messages) === 2) {
            $consumer->stop();
        }
    });
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    foreach (['warehouse-orders', 'billing-orders'] as $subscription) {
        Log::shouldHaveReceived('error')->withArgs(
            static fn (string $message, array $context): bool => $context['subscription'] === $subscription,
        )->once();
    }
});

test('reports automatic discards again after the configured cooldown', function (): void {
    // --- Arrange ---
    $this->freezeTime();
    config()->set('spoolrail.exception_cooldown', 10);
    $driver = new RuntimeDriver;
    $driver->batches['warehouse-orders'] = [[
        new Delivery('{broken', 'first', transportMessageId: 'first'),
        new Delivery('{different', 'suppressed', transportMessageId: 'suppressed'),
        runtimeDelivery('advance-time'),
        new Delivery('{broken', 'after-cooldown', transportMessageId: 'after-cooldown'),
        runtimeDelivery('finish'),
    ]];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, function () use ($consumer): void {
        if (count(RecordingMessageHandler::$messages) === 1) {
            $this->travel(10)->seconds();
        } else {
            $consumer->stop();
        }
    });
    $reported = [];
    Log::partialMock()->shouldReceive('error')->twice()->andReturnUsing(
        static function (string $message, array $context) use (&$reported): void {
            $reported[] = $context['transport_message_id'];
        },
    );

    // --- Act ---
    $consumer->consume(['warehouse-orders']);

    // --- Assert ---
    expect($reported)->toBe(['first', 'after-cooldown']);
    expect($driver->acknowledged)->toBe(['first', 'suppressed', 'advance-time', 'after-cooldown', 'finish']);
});

test('reports every automatic discard when the cooldown is disabled', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.exception_cooldown', 0);
    $driver = new RuntimeDriver;
    $driver->batches['warehouse-orders'] = [[
        new Delivery('{broken', 'first'),
        new Delivery('{broken', 'second'),
        runtimeDelivery('finish'),
    ]];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Log::spy();

    // --- Act ---
    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, $consumer->stop(...));
    $consumer->consume(['warehouse-orders']);

    // --- Assert ---
    Log::shouldHaveReceived('error')->twice();
});

test('still reports an automatic discard when the limiter fails', function (): void {
    // --- Arrange ---
    $driver = new RuntimeDriver;
    $driver->batches['warehouse-orders'] = [[new Delivery('{broken', 'invalid')]];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    $limiter = $this->mock(RateLimiter::class);
    $consumer = app(SubscriptionConsumer::class);
    $limiter->shouldReceive('attempt')->andReturnUsing(static function () use ($consumer): never {
        $consumer->stop();

        throw new RuntimeException('Cache unavailable.');
    });
    Log::spy();

    // --- Act ---
    $consumer->consume(['warehouse-orders']);

    // --- Assert ---
    Log::shouldHaveReceived('error')->once();
    expect($driver->acknowledged)->toBe(['invalid']);
    expect($this->consumerFailures)->toBe([]);
});

test('preserves excessive JSON depth without passing it to the invalid envelope policy', function (): void {
    // --- Arrange ---
    $driver = new RuntimeDriver;
    $driver->batches = [
        'warehouse-orders' => [[new Delivery(str_repeat('[', 512).'0'.str_repeat(']', 512), 'too-deep')]],
        'billing-orders' => [[new Delivery('[{"schema":"future"}]', 'unsupported-list')]],
        'healthy-orders' => [[runtimeDelivery('healthy-1')]],
    ];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'healthy-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    $envelopes = [];
    Spoolrail::discardInvalidMessagesWhen(static function (array $envelope) use (&$envelopes): bool {
        $envelopes[] = $envelope;

        return false;
    });

    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, $consumer->stop(...));

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders', 'healthy-orders']);

    // --- Assert ---
    expect($driver->acknowledged)->toBe(['healthy-1']);
    expect($driver->released)->toBe(['too-deep', 'unsupported-list']);
    expect($envelopes)->toBe([[['schema' => 'future']]]);
    expect($this->consumerFailures)->toHaveCount(2);
});

test('requires an explicit true decision before discarding an invalid envelope', function (): void {
    // --- Arrange ---
    $driver = new RuntimeDriver;
    $driver->batches['warehouse-orders'] = [[new Delivery('{}', 'warehouse-invalid')]];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    $consumer = app(SubscriptionConsumer::class);
    Spoolrail::discardInvalidMessagesWhen(static function () use ($consumer): int {
        $consumer->stop();

        return 1;
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders']);

    // --- Assert ---
    expect($driver->acknowledged)->toBe([]);
    expect($driver->released)->toBe(['warehouse-invalid']);
});

test('preserves the delivery and batch tail when the invalid envelope policy throws', function (): void {
    // --- Arrange ---
    $failure = new Error('Invalid envelope policy failed.');
    $driver = new RuntimeDriver;
    $driver->batches['warehouse-orders'] = [[
        new Delivery('{}', 'warehouse-invalid'),
        runtimeDelivery('warehouse-tail'),
    ]];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    $consumer = app(SubscriptionConsumer::class);
    $laterPolicyEvaluated = false;
    Spoolrail::discardInvalidMessagesWhen(static function () use ($failure, $consumer): bool {
        $consumer->stop();

        throw $failure;
    });
    Spoolrail::discardInvalidMessagesWhen(static function () use (&$laterPolicyEvaluated, $consumer): bool {
        $laterPolicyEvaluated = true;
        $consumer->stop();

        return true;
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders']);

    // --- Assert ---
    expect($laterPolicyEvaluated)->toBeFalse();
    expect($driver->acknowledged)->toBe([]);
    expect($driver->released)->toBe(['warehouse-invalid', 'warehouse-tail']);
    expect($this->consumerFailures)->toHaveCount(1);
    expect($this->consumerFailures[0]->getPrevious())->toBe($failure);
});

test('leaves an uncertain discard unsettled and releases its batch tail without reporting success', function (): void {
    // --- Arrange ---
    $failure = new RuntimeException('Discard acknowledgment failed.');
    $driver = new RuntimeDriver;
    $driver->batches['warehouse-orders'] = [[
        new Delivery('{broken', 'warehouse-invalid'),
        runtimeDelivery('warehouse-tail'),
    ]];
    $driver->batches['billing-orders'] = [[runtimeDelivery('billing-1')]];
    $driver->acknowledgmentFailures['warehouse-invalid'] = $failure;
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Log::spy();

    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, $consumer->stop(...));

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    expect($driver->acknowledged)->toBe(['billing-1']);
    expect($driver->released)->toBe(['warehouse-tail']);
    expect($driver->events)->toContain('acknowledge:warehouse-invalid');
    expect($driver->events)->not->toContain('release:warehouse-invalid');
    expect($this->consumerFailures)->toHaveCount(1);
    expect($this->consumerFailures[0]->getPrevious())->toBe($failure);
    Log::shouldNotHaveReceived('error');
});

test('continues the batch when reporting a successful discard throws', function (): void {
    // --- Arrange ---
    $driver = new RuntimeDriver;
    $driver->batches['warehouse-orders'] = [[
        new Delivery('{broken', 'warehouse-invalid'),
        runtimeDelivery('warehouse-tail'),
    ]];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Log::partialMock()->shouldReceive('error')->once()->andThrow(new RuntimeException('Logger unavailable.'));

    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, $consumer->stop(...));

    // --- Act ---
    $consumer->consume(['warehouse-orders']);

    // --- Assert ---
    expect($driver->acknowledged)->toBe(['warehouse-invalid', 'warehouse-tail']);
    expect($driver->released)->toBe([]);
    expect($this->consumerFailures)->toBe([]);
});

test('preserves queue failures without treating them as invalid source envelopes', function (): void {
    // --- Arrange ---
    $failure = InvalidMessageException::invalidId();
    $driver = new RuntimeDriver;
    $driver->batches['warehouse-orders'] = [[runtimeDelivery('warehouse-valid')]];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::discardInvalidMessagesWhen(static function (): bool {
        throw new LogicException('A queue exception must not invoke the envelope policy.');
    });
    $queue = Mockery::mock(Queue::class);

    $this->mock(QueueFactory::class)->shouldReceive('connection')->andReturn($queue);

    $consumer = app(SubscriptionConsumer::class);
    $queue->shouldReceive('push')->once()->andReturnUsing(static function () use ($consumer, $failure): void {
        $consumer->stop();

        throw $failure;
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders']);

    // --- Assert ---
    expect($driver->acknowledged)->toBe([]);
    expect($driver->released)->toBe(['warehouse-valid']);
    expect($this->consumerFailures)->toHaveCount(1);
    expect($this->consumerFailures[0]->getPrevious())->toBe($failure);
});

test("starts a lane's next receive only after its current batch settles", function (): void {
    // --- Arrange ---
    $driver = new RuntimeDriver;
    $driver->batches = [
        'warehouse-orders' => [
            [runtimeDelivery('warehouse-1'), runtimeDelivery('warehouse-2')],
            [runtimeDelivery('warehouse-3')],
        ],
        'billing-orders' => [[runtimeDelivery('billing-1')]],
    ];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, static function () use ($consumer): void {
        if (count(RecordingMessageHandler::$messages) === 4) {
            $consumer->stop();
        }
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    $warehouseReceives = array_keys(
        $driver->events,
        'receive:warehouse-orders',
        true,
    );
    expect($warehouseReceives)->toHaveCount(2);

    $secondReceiveAt = $warehouseReceives[1];
    $batchSettledAt = array_search(
        'acknowledged:warehouse-2',
        $driver->events,
        true,
    );

    expect($batchSettledAt)->toBeInt();
    expect($secondReceiveAt)->toBeGreaterThan($batchSettledAt);
    expect($driver->acknowledged)->toContain('warehouse-3');
});

test('retries a failed receive after backoff while a healthy sibling continues', function (): void {
    // --- Arrange ---
    $failure = new RuntimeException('Warehouse receive failed.');
    $driver = new RuntimeDriver;
    $driver->receiveFailures['warehouse-orders'] = [$failure];
    $driver->batches['warehouse-orders'] = [[
        runtimeDelivery('warehouse-recovered'),
    ]];
    $driver->batches['billing-orders'] = [[
        runtimeDelivery('billing-1'),
        runtimeDelivery('billing-2'),
    ]];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    $consumer = app(AdvancingSubscriptionConsumer::class);
    Event::listen(JobProcessed::class, static function () use ($consumer): void {
        if (count(RecordingMessageHandler::$messages) === 3) {
            $consumer->stop();
        }
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    expect(array_map(
        static fn (Message $message): string => $message->payload['reference'],
        RecordingMessageHandler::$messages,
    ))->toBe(['billing-1', 'warehouse-recovered', 'billing-2']);
    expect($driver->acknowledged)->toBe([
        'billing-1',
        'warehouse-recovered',
        'billing-2',
    ]);
    expect($driver->released)->toBe([]);
    expect(array_keys($driver->events, 'receive:warehouse-orders', true))->toHaveCount(2);
    expect($this->consumerFailures)->toHaveCount(1);
    expect($this->consumerFailures[0]->getPrevious())->toBe($failure);
});

test('leaves an uncertain acknowledgment unsettled while releasing its batch tail', function (): void {
    // --- Arrange ---
    $failure = new RuntimeException('Warehouse acknowledgment failed.');
    $driver = new RuntimeDriver;
    $driver->batches = [
        'warehouse-orders' => [[
            runtimeDelivery('warehouse-1'),
            runtimeDelivery('warehouse-2'),
        ]],
        'billing-orders' => [[
            runtimeDelivery('billing-1'),
            runtimeDelivery('billing-2'),
        ]],
    ];
    $driver->acknowledgmentFailures['warehouse-1'] = $failure;
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, static function () use ($consumer): void {
        if (count(RecordingMessageHandler::$messages) === 3) {
            $consumer->stop();
        }
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    expect($driver->acknowledged)->toBe(['billing-1', 'billing-2']);
    expect($driver->released)->toBe(['warehouse-2']);
    expect($driver->events)->toContain('acknowledge:warehouse-1');
    expect($driver->events)->not->toContain('release:warehouse-1');
    expect($this->consumerFailures)->toHaveCount(1);
    expect($this->consumerFailures[0]->getPrevious())->toBe($failure);
});

test('continues releasing a failed batch after one release fails', function (): void {
    // --- Arrange ---
    $releaseFailure = new RuntimeException('Warehouse release failed.');
    $driver = new RuntimeDriver;
    $driver->batches = [
        'warehouse-orders' => [[
            new Delivery('{}', 'warehouse-invalid'),
            runtimeDelivery('warehouse-tail'),
        ]],
        'billing-orders' => [[runtimeDelivery('billing-1')]],
    ];
    $driver->releaseFailures['warehouse-invalid'] = $releaseFailure;
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, static function () use ($consumer): void {
        $consumer->stop();
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    expect($driver->acknowledged)->toBe(['billing-1']);
    expect($driver->events)->toContain(
        'release:warehouse-invalid',
        'release:warehouse-tail',
    );
    expect($driver->released)->toBe(['warehouse-tail']);
    expect($this->consumerFailures)->toHaveCount(2);
    expect($this->consumerFailures[1]->getPrevious())->toBe($releaseFailure);
});

test('wraps a shared reactor failure in ConsumerException when terminating the grouped consumer', function (): void {
    // --- Arrange ---
    $driver = new RuntimeDriver;
    $driver->reactorFailure = new RuntimeException('Shared reactor failed.');
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    $consumer = app(SubscriptionConsumer::class);

    // --- Act ---
    $caught = null;

    try {
        $consumer->consume(['warehouse-orders', 'billing-orders']);
    } catch (Throwable $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught)->toBeInstanceOf(ConsumerException::class);
    expect($caught?->getPrevious())->toBe($driver->reactorFailure);
    expect($this->consumerFailures)->toBe([]);
});

test('propagates PHP errors uncaught from the consume loop', function (): void {
    // --- Arrange ---
    $error = new TypeError('Unexpected internal type mismatch.');
    $driver = new RuntimeDriver;
    $driver->reactorFailure = $error;
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    $consumer = app(SubscriptionConsumer::class);

    // --- Act & Assert ---
    expect(fn () => $consumer->consume(['warehouse-orders']))
        ->toThrow($error);
    expect($this->consumerFailures)->toBe([]);
});

test('closes the driver once when consumption aborts on an exception or error', function (Throwable $failure): void {
    // --- Arrange ---
    $driver = new RuntimeDriver;
    $driver->reactorFailure = $failure;
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    $consumer = app(SubscriptionConsumer::class);

    // --- Act ---
    $caught = null;

    try {
        $consumer->consume(['warehouse-orders']);
    } catch (Throwable $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught)->toBeInstanceOf(Throwable::class);
    expect($driver->closeCount)->toBe(1);
})->with([
    'exception' => [fn (): Throwable => new RuntimeException('Shared reactor failed.')],
    'error' => [fn (): Throwable => new TypeError('Unexpected internal type mismatch.')],
]);

test('preserves the original failure when closing the driver throws during unwind', function (): void {
    // --- Arrange ---
    $driver = new RuntimeDriver;
    $driver->reactorFailure = new RuntimeException('Shared reactor failed.');
    $driver->closeFailure = new RuntimeException('Driver close failed.');
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    $consumer = app(SubscriptionConsumer::class);

    // --- Act ---
    $caught = null;

    try {
        $consumer->consume(['warehouse-orders']);
    } catch (Throwable $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught)->toBeInstanceOf(ConsumerException::class);
    expect($caught?->getPrevious())->toBe($driver->reactorFailure);
    expect($driver->closeCount)->toBe(1);
});

test('wraps a driver close failure on normal shutdown without closing twice', function (): void {
    // --- Arrange ---
    $driver = new RuntimeDriver;
    $driver->batches['warehouse-orders'] = [[runtimeDelivery('warehouse-1')]];
    $driver->closeFailure = new RuntimeException('Driver close failed.');
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, $consumer->stop(...));

    // --- Act ---
    $caught = null;

    try {
        $consumer->consume(['warehouse-orders']);
    } catch (Throwable $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught)->toBeInstanceOf(ConsumerException::class);
    expect($caught?->getPrevious())->toBe($driver->closeFailure);
    expect($driver->closeCount)->toBe(1);
});

test('defers an in-progress handoff without acknowledging or reporting an exception', function (): void {
    // --- Arrange ---
    $delivery = runtimeDelivery('warehouse-1');
    $message = (new MessageEnvelope)->decode($delivery->body);
    $handoffKey = 'spoolrail:handoff:'.hash('xxh128', "warehouse-orders:$message->id");
    Cache::lock("$handoffKey:attempt", 60)->get();

    $driver = new RuntimeDriver;
    $driver->batches = [
        'warehouse-orders' => [[
            $delivery,
            runtimeDelivery('warehouse-tail'),
        ]],
        'billing-orders' => [[runtimeDelivery('billing-1')]],
    ];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');

    Log::spy();
    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, static function () use ($consumer): void {
        $consumer->stop();
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    expect($driver->acknowledged)->toBe(['billing-1']);
    expect($driver->released)->toBe(['warehouse-1', 'warehouse-tail']);
    expect($this->consumerFailures)->toBe([]);
    Log::shouldHaveReceived('warning')->once();
});

test('reports different invalid messages in one subscription while throttling repeats of the same problem', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.exception_cooldown', 60);
    $driver = new RuntimeDriver;
    $driver->batches['warehouse-orders'] = [
        [new Delivery('{"id":"first-invalid-id"}', 'invalid-id')],
        [new Delivery('{"id":"second-invalid-id"}', 'another-invalid-id')],
        [new Delivery('{"id":"01890a5d-ac96-774b-bcd0-48f622f3e798","type":"order.created","payload":{},"published_at":"yesterday"}', 'invalid-timestamp')],
        [runtimeDelivery('warehouse-recovered')],
    ];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');

    $consumer = app(AdvancingSubscriptionConsumer::class);
    Event::listen(JobProcessed::class, $consumer->stop(...));

    // --- Act ---
    $consumer->consume(['warehouse-orders']);

    // --- Assert ---
    expect($driver->released)->toBe(['invalid-id', 'another-invalid-id', 'invalid-timestamp']);
    expect(array_map(
        static fn (Throwable $failure): ?string => $failure->getPrevious()?->getMessage(),
        $this->consumerFailures,
    ))->toBe([
        InvalidMessageException::invalidId()->getMessage(),
        InvalidMessageException::invalidTimestamp()->getMessage(),
    ]);
});

test('rejects mixed connections during resolution', function (): void {
    config()->set('spoolrail.connections.other', ['driver' => 'array']);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('other');

    expect(fn () => app(SubscriptionConsumer::class)->consume(['warehouse-orders', 'billing-orders']))
        ->toThrow(ConfigurationException::class, 'A consumer process cannot mix Spoolrail connections.');
    expect(fn () => app(SubscriptionConsumer::class)->ensureCanConsume(['warehouse-orders', 'billing-orders']))
        ->toThrow(ConfigurationException::class, 'A consumer process cannot mix Spoolrail connections.');
});

test('releases a batch returned after shutdown while draining prior work', function (): void {
    // --- Arrange ---
    $driver = new RuntimeDriver;
    $driver->batches = [
        'warehouse-orders' => [[
            runtimeDelivery('warehouse-1'),
            runtimeDelivery('warehouse-2'),
        ]],
        'billing-orders' => [[runtimeDelivery('billing-late')]],
    ];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, static function () use ($consumer): void {
        $consumer->stop();
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    expect(array_map(
        static fn (Message $message): string => $message->payload['reference'],
        RecordingMessageHandler::$messages,
    ))->toBe(['warehouse-1', 'warehouse-2']);
    expect($driver->acknowledged)->toBe(['warehouse-1', 'warehouse-2']);
    expect($driver->released)->toBe(['billing-late']);
    expect($driver->closeCount)->toBe(1);
});

test('closes a pending receive after buffered work drains during shutdown', function (): void {
    // --- Arrange ---
    $driver = new RuntimeDriver;
    $driver->settlementsBeforeReceives = true;
    $driver->batches = [
        'warehouse-orders' => [[runtimeDelivery('warehouse-1')]],
        'billing-orders' => [[runtimeDelivery('billing-late')]],
    ];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, static function () use ($consumer): void {
        $consumer->stop();
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    expect($driver->acknowledged)->toBe(['warehouse-1']);
    expect($driver->released)->toBe([]);
    expect($driver->cancelledReceives)->toBe(['billing-orders']);
    expect($driver->closed)->toBeTrue();
});

test('processes synchronous driver lanes through the same scheduler', function (): void {
    // --- Arrange ---
    $driver = new SynchronousRuntimeDriver;
    $driver->batches = [
        'warehouse-orders' => [[runtimeDelivery('warehouse-1')]],
        'billing-orders' => [[runtimeDelivery('billing-1')]],
    ];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, static function () use ($consumer): void {
        if (count(RecordingMessageHandler::$messages) === 2) {
            $consumer->stop();
        }
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    expect(array_map(
        static fn (Message $message): string => $message->payload['reference'],
        RecordingMessageHandler::$messages,
    ))->toBe(['warehouse-1', 'billing-1']);
    expect($driver->acknowledged)->toBe(['warehouse-1', 'billing-1']);
});

test('acknowledges a queued delivery and continues the batch when completion lock retention fails', function (): void {
    // --- Arrange ---
    $completionFailuresRemaining = 1;
    $store = Mockery::mock(ArrayStore::class)->makePartial();
    $store->shouldReceive('lock')->andReturnUsing(
        static function (string $name, int $seconds = 0, ?string $owner = null) use ($store, &$completionFailuresRemaining): ArrayLock {
            if (str_ends_with($name, ':completed') && $owner !== null && $completionFailuresRemaining > 0) {
                $completionFailuresRemaining--;

                return new class($store, $name, $seconds, $owner) extends ArrayLock
                {
                    public function acquire(): bool
                    {
                        throw new RuntimeException('Cache store disconnected.');
                    }
                };
            }

            return new ArrayLock($store, $name, $seconds, $owner);
        },
    );

    Cache::extend('consumer_failed_completion', fn (): Repository => Cache::repository($store));
    config()->set('cache.stores.consumer_failed_completion', ['driver' => 'consumer_failed_completion']);
    config()->set('spoolrail.handoff_idempotency.cache_store', 'consumer_failed_completion');

    $driver = new RuntimeDriver;
    $driver->batches = [
        'warehouse-orders' => [[
            runtimeDelivery('warehouse-1'),
            runtimeDelivery('warehouse-2'),
        ]],
    ];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');

    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, static function () use ($consumer): void {
        if (count(RecordingMessageHandler::$messages) === 2) {
            $consumer->stop();
        }
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders']);

    // --- Assert ---
    expect(array_map(
        static fn (Message $message): string => $message->payload['reference'],
        RecordingMessageHandler::$messages,
    ))->toBe(['warehouse-1', 'warehouse-2']);
    expect($driver->acknowledged)->toBe(['warehouse-1', 'warehouse-2']);
    expect($driver->released)->toBe([]);
    expect($this->consumerFailures)->toHaveCount(1);
    expect($this->consumerFailures[0])->toBeInstanceOf(ConsumerException::class);
    expect($this->consumerFailures[0]->getPrevious()?->getMessage())->toBe('Cache store disconnected.');
});

test('rejects an AWS consumer when handoff idempotency expiry does not exceed visibility timeout', function (int $expiry, int $visibilityTimeout): void {
    // --- Arrange ---
    config()->set('spoolrail.handoff_idempotency.expiry', $expiry);
    config()->set('spoolrail.connections.snssqs', [
        'driver' => 'snssqs',
        'region' => 'us-east-1',
        'account_id' => '123456789012',
        'visibility_timeout' => $visibilityTimeout,
    ]);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('snssqs');

    // --- Act / Assert ---
    expect(fn () => app(SubscriptionConsumer::class)->ensureCanConsume(['warehouse-orders']))
        ->toThrow(
            ConfigurationException::class,
            "Spoolrail Queue handoff idempotency expiry ($expiry seconds) must be greater than connection [snssqs] setting [visibility_timeout] ($visibilityTimeout seconds).",
        );
})->with([
    'equal to visibility timeout' => [600, 600],
    'less than visibility timeout' => [599, 600],
]);

test('accepts an AWS consumer when handoff idempotency expiry exceeds visibility timeout', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.handoff_idempotency.expiry', 601);
    config()->set('spoolrail.connections.snssqs', [
        'driver' => 'snssqs',
        'region' => 'us-east-1',
        'account_id' => '123456789012',
        'visibility_timeout' => 600,
    ]);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('snssqs');

    // --- Act / Assert ---
    expect(fn () => app(SubscriptionConsumer::class)->ensureCanConsume(['warehouse-orders']))
        ->not->toThrow(Throwable::class);
});

test('rejects a Google Pub/Sub consumer when handoff idempotency expiry does not exceed acknowledgment deadline', function (int $expiry, int $acknowledgmentDeadline): void {
    // --- Arrange ---
    $previous = getenv('PUBSUB_EMULATOR_HOST');
    putenv('PUBSUB_EMULATOR_HOST=127.0.0.1:8085');
    $this->beforeApplicationDestroyed(static function () use ($previous): void {
        $previous === false ? putenv('PUBSUB_EMULATOR_HOST') : putenv("PUBSUB_EMULATOR_HOST=$previous");
    });

    config()->set('spoolrail.handoff_idempotency.expiry', $expiry);
    config()->set('spoolrail.connections.pubsub', [
        'driver' => 'pubsub',
        'project_id' => 'spoolrail-production',
        'acknowledgment_deadline' => $acknowledgmentDeadline,
    ]);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('pubsub');

    // --- Act / Assert ---
    expect(fn () => app(SubscriptionConsumer::class)->ensureCanConsume(['warehouse-orders']))
        ->toThrow(
            ConfigurationException::class,
            "Spoolrail Queue handoff idempotency expiry ($expiry seconds) must be greater than connection [pubsub] setting [acknowledgment_deadline] ($acknowledgmentDeadline seconds).",
        );
})->with([
    'equal to acknowledgment deadline' => [600, 600],
    'less than acknowledgment deadline' => [599, 600],
]);

test('accepts a Google Pub/Sub consumer when handoff idempotency expiry exceeds acknowledgment deadline', function (): void {
    // --- Arrange ---
    $previous = getenv('PUBSUB_EMULATOR_HOST');
    putenv('PUBSUB_EMULATOR_HOST=127.0.0.1:8085');
    $this->beforeApplicationDestroyed(static function () use ($previous): void {
        $previous === false ? putenv('PUBSUB_EMULATOR_HOST') : putenv("PUBSUB_EMULATOR_HOST=$previous");
    });

    config()->set('spoolrail.handoff_idempotency.expiry', 601);
    config()->set('spoolrail.connections.pubsub', [
        'driver' => 'pubsub',
        'project_id' => 'spoolrail-production',
        'acknowledgment_deadline' => 600,
    ]);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('pubsub');

    // --- Act / Assert ---
    expect(fn () => app(SubscriptionConsumer::class)->ensureCanConsume(['warehouse-orders']))
        ->not->toThrow(Throwable::class);
});

test('ignores unrelated connections and RabbitMQ heartbeat during consumer preflight', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.handoff_idempotency.expiry', 30);
    config()->set('spoolrail.connections.rabbitmq.heartbeat', 600);
    config()->set('spoolrail.connections.snssqs', [
        'driver' => 'snssqs',
        'region' => 'us-east-1',
        'account_id' => '123456789012',
        'visibility_timeout' => 600,
    ]);
    config()->set('spoolrail.connections.pubsub', [
        'driver' => 'pubsub',
        'project_id' => 'spoolrail-production',
        'acknowledgment_deadline' => 600,
    ]);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('rabbitmq');

    // --- Act / Assert ---
    expect(fn () => app(SubscriptionConsumer::class)->ensureCanConsume(['warehouse-orders']))
        ->not->toThrow(Throwable::class);
});

test('rejects topology-managed drivers during consumer resolution when the ownership prefix is missing or invalid', function (?string $prefix, string $expectedError): void {
    // --- Arrange ---
    config()->set('spoolrail.prefix', $prefix);
    $driver = Mockery::mock(Driver::class, CanManageTopology::class);
    $driver->shouldNotReceive('receive');
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');

    // --- Act / Assert ---
    expect(fn () => app(SubscriptionConsumer::class)->ensureCanConsume(['warehouse-orders']))
        ->toThrow(ConfigurationException::class, $expectedError);
    expect(fn () => app(SubscriptionConsumer::class)->consume(['warehouse-orders']))
        ->toThrow(ConfigurationException::class, $expectedError);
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

test('allows array and unmanaged drivers to consume without an ownership prefix', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.prefix');
    $driver = new RuntimeDriver;
    $driver->batches = [
        'runtime-orders' => [[runtimeDelivery('runtime-1')]],
    ];
    registerRuntimeDriver($driver);

    Spoolrail::subscribe('orders', 'array-orders', RecordingMessageHandler::class);
    Spoolrail::subscribe('orders', 'runtime-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::publish('orders', Message::make('order.created', ['reference' => 'array-1']));

    $arrayConsumer = app(SubscriptionConsumer::class);
    $runtimeConsumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, static function () use ($runtimeConsumer): void {
        if (count(RecordingMessageHandler::$messages) === 2) {
            $runtimeConsumer->stop();
        }
    });

    // --- Act ---
    $arrayConsumer->ensureCanConsume(['array-orders']);
    $runtimeConsumer->ensureCanConsume(['runtime-orders']);
    $arrayConsumer->consume(['array-orders'], stopWhenIdle: true);
    $runtimeConsumer->consume(['runtime-orders']);

    // --- Assert ---
    expect(array_map(
        static fn (Message $message): string => $message->payload['reference'],
        RecordingMessageHandler::$messages,
    ))->toBe(['array-1', 'runtime-1']);
});

test('batches acknowledgments for an async queue when a lane buffer empties', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'null');
    $driver = new BatchingRuntimeDriver;
    $driver->batches['warehouse-orders'] = [[
        runtimeDelivery('warehouse-1'),
        runtimeDelivery('warehouse-2'),
        runtimeDelivery('warehouse-3'),
    ]];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');

    $consumed = [];
    $consumer = app(SubscriptionConsumer::class);
    Event::listen(MessageQueued::class, static function (MessageQueued $event) use (&$consumed, $consumer): void {
        $consumed[] = $event->message->payload['reference'];

        if (count($consumed) === 3) {
            $consumer->stop();
        }
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders']);

    // --- Assert ---
    expect($consumed)->toBe(['warehouse-1', 'warehouse-2', 'warehouse-3']);
    expect($driver->acknowledgeBatches)->toBe([['warehouse-1', 'warehouse-2', 'warehouse-3']]);
    expect($driver->acknowledged)->toBe([]);
});

test('flushes acknowledgments mid-batch at the driver batch size and pauses handoffs until settled', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'null');
    $driver = new BatchingRuntimeDriver;
    $driver->batchSize = 2;
    $driver->batches['warehouse-orders'] = [[
        runtimeDelivery('warehouse-1'),
        runtimeDelivery('warehouse-2'),
        runtimeDelivery('warehouse-3'),
        runtimeDelivery('warehouse-4'),
        runtimeDelivery('warehouse-5'),
    ]];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');

    $consumedCount = 0;
    $consumer = app(SubscriptionConsumer::class);
    Event::listen(MessageQueued::class, static function (MessageQueued $event) use ($driver, &$consumedCount, $consumer): void {
        $reference = $event->message->payload['reference'];
        $driver->events[] = "consumed:$reference";
        $consumedCount++;

        if ($consumedCount === 5) {
            $consumer->stop();
        }
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders']);

    // --- Assert ---
    expect($driver->acknowledgeBatches)->toBe([
        ['warehouse-1', 'warehouse-2'],
        ['warehouse-3', 'warehouse-4'],
        ['warehouse-5'],
    ]);
    $firstBatchSettledAt = array_search('acknowledgedBatch:warehouse-1,warehouse-2', $driver->events, true);
    $thirdConsumedAt = array_search('consumed:warehouse-3', $driver->events, true);
    expect($firstBatchSettledAt)->toBeInt();
    expect($thirdConsumedAt)->toBeInt();
    expect($thirdConsumedAt)->toBeGreaterThan($firstBatchSettledAt);
});

test('reports automatic discards only for confirmed deliveries in a partial batch acknowledgment failure', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'null');
    $failure = new RuntimeException('Partial batch acknowledgment failure.');
    $driver = new BatchingRuntimeDriver;
    $driver->batchSize = 3;
    $driver->batches = [
        'warehouse-orders' => [[
            new Delivery('{broken', 'corrupt-1', transportMessageId: 'transport-corrupt-1'),
            runtimeDelivery('valid-1'),
            new Delivery('null', 'corrupt-2', transportMessageId: 'transport-corrupt-2'),
            runtimeDelivery('warehouse-tail'),
        ]],
        'billing-orders' => [[runtimeDelivery('billing-1')]],
    ];
    $driver->batchAcknowledgmentOutcomes[] = [['corrupt-1', 'valid-1'], $failure];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');

    $loggedDiscards = [];
    Log::partialMock()->shouldReceive('error')->once()->andReturnUsing(
        static function (string $_message, array $context) use (&$loggedDiscards): void {
            $loggedDiscards[] = $context['transport_message_id'];
        },
    );

    $consumer = app(SubscriptionConsumer::class);
    Event::listen(MessageQueued::class, static function (MessageQueued $event) use ($consumer): void {
        if ($event->message->payload['reference'] === 'billing-1') {
            $consumer->stop();
        }
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    expect($loggedDiscards)->toBe(['transport-corrupt-1']);
    expect($driver->releaseBatches)->toBe([['warehouse-tail']]);
    expect($this->consumerFailures)->toHaveCount(1);
    expect($this->consumerFailures[0]->getPrevious())->toBe($failure);
});

test('reports automatic discards accurately when a batching driver uses non-object array receipts', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'null');
    $failure = new RuntimeException('Partial batch acknowledgment failure.');
    $corruptOne = ['id' => 1, 'handle' => 'corrupt-1'];
    $validOne = ['id' => 2, 'handle' => 'valid-1'];
    $corruptTwo = ['id' => 3, 'handle' => 'corrupt-2'];
    $driver = new class($corruptOne, $validOne, $corruptTwo, $failure) implements CanBatchSettlement, CanClose, CanWaitForConsumerIo, Driver
    {
        /** @var list<list<Delivery<array{id: int, handle: string}>>> */
        public array $batches = [];

        /** @var list<Closure(): void> */
        private array $operations = [];

        /**
         * @param  array{id: int, handle: string}  $corruptOne
         * @param  array{id: int, handle: string}  $validOne
         * @param  array{id: int, handle: string}  $corruptTwo
         */
        public function __construct(
            private array $corruptOne,
            private array $validOne,
            private array $corruptTwo,
            private Throwable $failure,
        ) {
            $validMessage = (new MessageEnvelope)->encode(
                Message::make('order.created', ['reference' => 'valid-1'])
                    ->withPublishedAt(CarbonImmutable::parse('2026-08-28T12:00:00Z')),
            );

            $this->batches = [[
                new Delivery('{broken', $this->corruptOne, transportMessageId: 'transport-corrupt-1'),
                new Delivery($validMessage, $this->validOne),
                new Delivery('null', $this->corruptTwo, transportMessageId: 'transport-corrupt-2'),
            ]];
        }

        public function publish(string $topic, string $body, array $headers, ?string $orderingKey = null): void {}

        public function receive(string $subscription, Closure $received, Closure $fail): void
        {
            $batch = array_shift($this->batches) ?? [];
            $this->operations[] = static fn () => $received($batch);
        }

        public function acknowledge(mixed $receipt, Closure $acknowledged, Closure $fail): void {}

        public function release(mixed $receipt, Closure $released, Closure $fail): void {}

        public function settlementBatchSize(): int
        {
            return 3;
        }

        public function acknowledgeBatch(array $receipts, Closure $settled): void
        {
            $this->operations[] = function () use ($settled): void {
                $settled([$this->corruptTwo, $this->validOne], $this->failure);
            };
        }

        public function releaseBatch(array $receipts, Closure $released, Closure $fail): void
        {
            $this->operations[] = $released;
        }

        public function waitForConsumerIo(): void
        {
            $operation = array_shift($this->operations);

            if ($operation instanceof Closure) {
                $operation();
            }
        }

        public function close(): void {}
    };
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');

    $logged = [];
    Log::partialMock()->shouldReceive('error')->once()->andReturnUsing(
        static function (string $_message, array $context) use (&$logged): void {
            $logged[] = $context;
        },
    );

    $consumer = app(SubscriptionConsumer::class);
    $driver->batches[] = [];

    // --- Act ---
    Event::listen(MessageQueued::class, static function () use ($consumer): void {
        $consumer->stop();
    });
    $consumer->consume(['warehouse-orders']);

    // --- Assert ---
    expect($logged)->toHaveCount(1);
    expect($logged[0]['transport_message_id'])->toBe('transport-corrupt-2');
    expect($logged[0]['body_fingerprint'])->toBe(hash('sha256', 'null'));
    expect($this->consumerFailures)->toHaveCount(1);
    expect($this->consumerFailures[0]->getPrevious())->toBe($failure);
});

test('frees handed-off deliveries before batch acknowledgment or release completes', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'null');
    $driver = new BatchingRuntimeDriver;
    $driver->batchSize = 4;
    $weakDeliveries = [];
    $populateBatches = static function () use ($driver, &$weakDeliveries): void {
        $validOne = runtimeDelivery('warehouse-1');
        $corrupt = new Delivery('{broken', 'warehouse-corrupt', headers: ['trace' => str_repeat('x', 1_024)], transportMessageId: 'transport-corrupt');
        $validThree = runtimeDelivery('warehouse-3');
        $retryable = new Delivery('{}', 'warehouse-invalid');
        $tail = runtimeDelivery('warehouse-tail');
        $late = runtimeDelivery('billing-late');

        $weakDeliveries = [
            'warehouse-1' => WeakReference::create($validOne),
            'warehouse-corrupt' => WeakReference::create($corrupt),
            'warehouse-3' => WeakReference::create($validThree),
            'warehouse-invalid' => WeakReference::create($retryable),
            'warehouse-tail' => WeakReference::create($tail),
            'billing-late' => WeakReference::create($late),
        ];

        $driver->batches = [
            'warehouse-orders' => [[$validOne, $corrupt, $validThree, $retryable, $tail]],
            'billing-orders' => [[$late]],
        ];
    };
    $populateBatches();
    unset($populateBatches);

    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');

    $reportedFailures = 0;
    app()->instance(ExceptionHandler::class, new class($reportedFailures) implements ExceptionHandler
    {
        public function __construct(private int &$reportedFailures) {}

        public function report(Throwable $e): void
        {
            $this->reportedFailures++;
        }

        public function shouldReport(Throwable $e): bool
        {
            return true;
        }

        public function render($request, Throwable $e): mixed
        {
            throw $e;
        }

        public function renderForConsole($output, Throwable $e): void {}
    });

    $loggedDiscards = [];
    Log::partialMock()->shouldReceive('error')->once()->andReturnUsing(
        static function (string $_message, array $context) use (&$loggedDiscards): void {
            $loggedDiscards[] = $context;
        },
    );

    $retainedDuringPendingAck = null;
    $retainedDuringInFlightAck = null;
    $retainedDuringInFlightRelease = null;
    $retainedAfterShutdownReceive = null;
    $consumer = app(SubscriptionConsumer::class);

    Event::listen(MessageQueueing::class, static function (MessageQueueing $event) use ($driver, &$weakDeliveries, &$retainedDuringPendingAck): void {
        if ($event->message->payload['reference'] === 'warehouse-3') {
            $retainedDuringPendingAck = [
                'ack_batch_started' => $driver->acknowledgeBatches !== [],
                'warehouse-1' => $weakDeliveries['warehouse-1']->get() instanceof Delivery,
                'warehouse-corrupt' => $weakDeliveries['warehouse-corrupt']->get() instanceof Delivery,
            ];
        }
    });

    Event::listen(MessageQueued::class, static function (MessageQueued $event) use ($consumer): void {
        if ($event->message->payload['reference'] === 'warehouse-3') {
            $consumer->stop();
        }
    });

    $driver->onWait = static function () use (
        $driver,
        &$weakDeliveries,
        &$retainedDuringInFlightAck,
        &$retainedDuringInFlightRelease,
        &$retainedAfterShutdownReceive,
    ): void {
        if (
            $retainedDuringInFlightAck === null
            && in_array('acknowledgeBatch:warehouse-1,warehouse-corrupt,warehouse-3', $driver->events, true)
            && ! in_array('acknowledgedBatch:warehouse-1,warehouse-corrupt,warehouse-3', $driver->events, true)
        ) {
            $retainedDuringInFlightAck = [
                'warehouse-1' => $weakDeliveries['warehouse-1']->get() instanceof Delivery,
                'warehouse-corrupt' => $weakDeliveries['warehouse-corrupt']->get() instanceof Delivery,
                'warehouse-3' => $weakDeliveries['warehouse-3']->get() instanceof Delivery,
                'warehouse-invalid' => $weakDeliveries['warehouse-invalid']->get() instanceof Delivery,
                'warehouse-tail' => $weakDeliveries['warehouse-tail']->get() instanceof Delivery,
            ];
        }

        if (
            $retainedDuringInFlightRelease === null
            && in_array('releaseBatch:warehouse-invalid,warehouse-tail', $driver->events, true)
            && ! in_array('releasedBatch:warehouse-invalid,warehouse-tail', $driver->events, true)
        ) {
            $retainedDuringInFlightRelease = [
                'warehouse-invalid' => $weakDeliveries['warehouse-invalid']->get() instanceof Delivery,
                'warehouse-tail' => $weakDeliveries['warehouse-tail']->get() instanceof Delivery,
            ];
        }

        if (
            $retainedAfterShutdownReceive === null
            && in_array('releaseBatch:billing-late', $driver->events, true)
            && ! in_array('releasedBatch:billing-late', $driver->events, true)
        ) {
            $retainedAfterShutdownReceive = $weakDeliveries['billing-late']->get() instanceof Delivery;
        }
    };

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    expect($retainedDuringPendingAck)->toBe([
        'ack_batch_started' => false,
        'warehouse-1' => false,
        'warehouse-corrupt' => false,
    ]);
    expect($retainedDuringInFlightAck)->toBe([
        'warehouse-1' => false,
        'warehouse-corrupt' => false,
        'warehouse-3' => false,
        'warehouse-invalid' => false,
        'warehouse-tail' => false,
    ]);
    expect($retainedDuringInFlightRelease)->toBe([
        'warehouse-invalid' => false,
        'warehouse-tail' => false,
    ]);
    expect($retainedAfterShutdownReceive)->toBeFalse();
    expect($reportedFailures)->toBe(1);
    expect($loggedDiscards)->toHaveCount(1);
    expect($loggedDiscards[0])->toMatchArray([
        'transport_message_id' => 'transport-corrupt',
        'body_fingerprint' => hash('sha256', '{broken'),
    ]);
});

test('frees discarded and valid deliveries before single async acknowledgment completes', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'null');
    $driver = new RuntimeDriver;
    $weakDeliveries = [];
    $populateBatches = static function () use ($driver, &$weakDeliveries): void {
        $corrupt = new Delivery('{broken', 'corrupt', headers: ['trace' => str_repeat('x', 1_024)], transportMessageId: 'transport-corrupt');
        $valid = runtimeDelivery('warehouse-1');

        $weakDeliveries = [
            'corrupt' => WeakReference::create($corrupt),
            'valid' => WeakReference::create($valid),
        ];

        $driver->batches['warehouse-orders'] = [[$corrupt, $valid]];
    };
    $populateBatches();
    unset($populateBatches);

    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');

    $loggedDiscards = [];
    Log::partialMock()->shouldReceive('error')->once()->andReturnUsing(
        static function (string $_message, array $context) use (&$loggedDiscards): void {
            $loggedDiscards[] = $context;
        },
    );

    $retainedWhileCorruptAckInFlight = null;
    $retainedWhileValidAckInFlight = null;
    $consumer = app(SubscriptionConsumer::class);
    Event::listen(MessageQueued::class, $consumer->stop(...));

    $driver->onWait = static function () use (
        $driver,
        &$weakDeliveries,
        &$retainedWhileCorruptAckInFlight,
        &$retainedWhileValidAckInFlight,
    ): void {
        if (
            $retainedWhileCorruptAckInFlight === null
            && in_array('acknowledge:corrupt', $driver->events, true)
            && ! in_array('acknowledged:corrupt', $driver->events, true)
        ) {
            $retainedWhileCorruptAckInFlight = $weakDeliveries['corrupt']->get() instanceof Delivery;
        }

        if (
            $retainedWhileValidAckInFlight === null
            && in_array('acknowledge:warehouse-1', $driver->events, true)
            && ! in_array('acknowledged:warehouse-1', $driver->events, true)
        ) {
            $retainedWhileValidAckInFlight = $weakDeliveries['valid']->get() instanceof Delivery;
        }
    };

    // --- Act ---
    $consumer->consume(['warehouse-orders']);

    // --- Assert ---
    expect($retainedWhileCorruptAckInFlight)->toBeFalse();
    expect($retainedWhileValidAckInFlight)->toBeFalse();
    expect($loggedDiscards)->toHaveCount(1);
    expect($loggedDiscards[0])->toMatchArray([
        'transport_message_id' => 'transport-corrupt',
        'body_fingerprint' => hash('sha256', '{broken'),
    ]);
});

test('sequences batch acknowledgment before batch release on a mid-batch handoff failure', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'null');
    $driver = new BatchingRuntimeDriver;
    $driver->batches = [
        'warehouse-orders' => [[
            runtimeDelivery('warehouse-1'),
            runtimeDelivery('warehouse-2'),
            new Delivery('{}', 'warehouse-invalid'),
            runtimeDelivery('warehouse-4'),
        ]],
        'billing-orders' => [[runtimeDelivery('billing-1')]],
    ];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');

    $consumed = [];
    $consumer = app(SubscriptionConsumer::class);
    Event::listen(MessageQueued::class, static function (MessageQueued $event) use (&$consumed, $consumer): void {
        $consumed[] = $event->message->payload['reference'];

        if (count($consumed) === 3) {
            $consumer->stop();
        }
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    expect($driver->acknowledgeBatches)->toContain(['warehouse-1', 'warehouse-2']);
    expect($driver->acknowledgeBatches)->toContain(['billing-1']);
    expect($driver->releaseBatches)->toBe([['warehouse-invalid', 'warehouse-4']]);
    $ackedAt = array_search('acknowledgedBatch:warehouse-1,warehouse-2', $driver->events, true);
    $releaseStartedAt = array_search('releaseBatch:warehouse-invalid,warehouse-4', $driver->events, true);
    expect($ackedAt)->toBeInt();
    expect($releaseStartedAt)->toBeInt();
    expect($releaseStartedAt)->toBeGreaterThan($ackedAt);
    expect($this->consumerFailures)->toHaveCount(1);
    expect($this->consumerFailures[0]->getPrevious())
        ->toBeInstanceOf(InvalidMessageException::class);
});

test('preserves backoff and does not release handed-off deliveries when a mid-batch failure flush also fails', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'null');
    $ackFailure = new RuntimeException('Broker ack failed.');
    $driver = new BatchingRuntimeDriver;
    $driver->batches['warehouse-orders'] = [
        [
            runtimeDelivery('warehouse-1'),
            new Delivery('{}', 'warehouse-invalid'),
            runtimeDelivery('warehouse-3'),
        ],
        [
            runtimeDelivery('warehouse-recovered'),
        ],
    ];
    $driver->batchAcknowledgmentOutcomes[] = [[], $ackFailure];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');

    $consumer = app(ClockedSubscriptionConsumer::class);
    $consumer->clock = 10.0;
    $driver->onWait = static function () use ($driver, $consumer): void {
        if ($driver->releaseBatches !== [] && $consumer->clock < 11.0) {
            $consumer->clock = 11.0;
        }
    };

    $consumed = [];
    Event::listen(MessageQueued::class, static function (MessageQueued $event) use (&$consumed, $consumer): void {
        $reference = $event->message->payload['reference'];
        $consumed[] = $reference;

        if ($reference === 'warehouse-recovered') {
            $consumer->stop();
        }
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders']);

    // --- Assert ---
    expect($consumed)->toBe(['warehouse-1', 'warehouse-recovered']);
    expect($driver->releaseBatches)->toBe([['warehouse-invalid', 'warehouse-3']]);
    expect($driver->acknowledgeBatches)->toBe([['warehouse-1'], ['warehouse-recovered']]);
    expect($this->consumerFailures)->toHaveCount(2);
    expect($this->consumerFailures[0]->getPrevious())
        ->toBeInstanceOf(InvalidMessageException::class);
    expect($this->consumerFailures[1]->getPrevious())->toBe($ackFailure);
});

test('finishes cleanly when a batch release fails', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'null');
    $releaseFailure = new RuntimeException('Batch release failed.');
    $driver = new BatchingRuntimeDriver;
    $driver->batches = [
        'warehouse-orders' => [[
            new Delivery('{}', 'warehouse-invalid'),
            runtimeDelivery('warehouse-tail'),
        ]],
        'billing-orders' => [[runtimeDelivery('billing-1')]],
    ];
    $driver->batchReleaseFailures[] = $releaseFailure;
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');

    $consumer = app(SubscriptionConsumer::class);
    Event::listen(MessageQueued::class, static function (MessageQueued $event) use ($consumer): void {
        if ($event->message->payload['reference'] === 'billing-1') {
            $consumer->stop();
        }
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    expect($driver->acknowledgeBatches)->toBe([['billing-1']]);
    expect($driver->releaseBatches)->toBe([['warehouse-invalid', 'warehouse-tail']]);
    expect($this->consumerFailures)->toHaveCount(2);
    expect($this->consumerFailures[1]->getPrevious())->toBe($releaseFailure);
});

test('flushes each delivery immediately when consuming onto the sync queue', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'sync');
    $driver = new BatchingRuntimeDriver;
    $driver->batchSize = 10;
    $driver->batches['warehouse-orders'] = [[
        runtimeDelivery('warehouse-1'),
        runtimeDelivery('warehouse-2'),
    ]];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');

    $consumer = app(SubscriptionConsumer::class);
    Event::listen(MessageQueued::class, static function (MessageQueued $event) use ($driver, $consumer): void {
        $reference = $event->message->payload['reference'];
        $driver->events[] = "consumed:$reference";

        if (count(RecordingMessageHandler::$messages) === 2) {
            $consumer->stop();
        }
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders']);

    // --- Assert ---
    expect($driver->acknowledgeBatches)->toBe([['warehouse-1'], ['warehouse-2']]);
    $firstAckedAt = array_search('acknowledgedBatch:warehouse-1', $driver->events, true);
    $secondConsumedAt = array_search('consumed:warehouse-2', $driver->events, true);
    expect($firstAckedAt)->toBeInt();
    expect($secondConsumedAt)->toBeInt();
    expect($secondConsumedAt)->toBeGreaterThan($firstAckedAt);
});

test('flushes overdue pending acknowledgments and yields to consumer I/O across busy lanes', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'null');
    $driver = new BatchingRuntimeDriver;
    $driver->batchSize = 10;
    $driver->batches = [
        'warehouse-orders' => [[
            runtimeDelivery('warehouse-1'),
            runtimeDelivery('warehouse-2'),
            runtimeDelivery('warehouse-3'),
            runtimeDelivery('warehouse-4'),
        ]],
        'billing-orders' => [[
            runtimeDelivery('billing-1'),
            runtimeDelivery('billing-2'),
        ]],
    ];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');

    $consumer = app(ClockedSubscriptionConsumer::class);
    $consumed = 0;
    Event::listen(MessageQueued::class, static function (MessageQueued $event) use ($driver, $consumer, &$consumed): void {
        $reference = $event->message->payload['reference'];
        $driver->events[] = "consumed:$reference";
        $consumed++;
        $consumer->clock += 0.6;

        if ($consumed === 6) {
            $consumer->stop();
        }
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    $overdueFlushStartedAt = array_search('acknowledgeBatch:warehouse-1,warehouse-2', $driver->events, true);
    $overdueFlushSettledAt = array_search('acknowledgedBatch:warehouse-1,warehouse-2', $driver->events, true);
    $thirdConsumedAt = array_search('consumed:warehouse-3', $driver->events, true);
    $billingFirstConsumedAt = array_search('consumed:billing-1', $driver->events, true);
    expect($driver->acknowledgeBatches)->toContain(['warehouse-1', 'warehouse-2']);
    expect($overdueFlushStartedAt)->toBeInt();
    expect($overdueFlushSettledAt)->toBeInt();
    expect($thirdConsumedAt)->toBeInt();
    expect($billingFirstConsumedAt)->toBeInt();
    expect($overdueFlushSettledAt)->toBeLessThan($thirdConsumedAt);
    expect($billingFirstConsumedAt)->toBeLessThan($thirdConsumedAt);
});

test('yields to consumer I/O after a slow sync handoff before starting a ready sibling lane', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'sync');
    $driver = new BatchingRuntimeDriver;
    $driver->deliverReceivesTogether = true;
    $driver->batches = [
        'warehouse-orders' => [[runtimeDelivery('warehouse-1')]],
        'billing-orders' => [[runtimeDelivery('billing-1')]],
    ];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');

    $consumer = app(ClockedSubscriptionConsumer::class);
    Event::listen(MessageQueued::class, static function (MessageQueued $event) use ($driver, $consumer): void {
        $reference = $event->message->payload['reference'];
        $driver->events[] = "consumed:$reference";

        if ($reference === 'warehouse-1') {
            $consumer->clock += 2.0;
        }

        if ($reference === 'billing-1') {
            $consumer->stop();
        }
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    $warehouseAckedAt = array_search('acknowledgedBatch:warehouse-1', $driver->events, true);
    $billingConsumedAt = array_search('consumed:billing-1', $driver->events, true);
    expect($warehouseAckedAt)->toBeInt();
    expect($billingConsumedAt)->toBeInt();
    expect($warehouseAckedAt)->toBeLessThan($billingConsumedAt);
});

test('drains pending acknowledgments and batch-releases late arrivals during graceful shutdown', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'null');
    $driver = new BatchingRuntimeDriver;
    $driver->batches = [
        'warehouse-orders' => [[
            runtimeDelivery('warehouse-1'),
            runtimeDelivery('warehouse-2'),
        ]],
        'billing-orders' => [[
            runtimeDelivery('billing-late-1'),
            runtimeDelivery('billing-late-2'),
        ]],
    ];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');

    $consumed = [];
    $consumer = app(SubscriptionConsumer::class);
    Event::listen(MessageQueued::class, static function (MessageQueued $event) use (&$consumed, $consumer): void {
        $consumed[] = $event->message->payload['reference'];
        $consumer->stop();
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    expect($consumed)->toBe(['warehouse-1', 'warehouse-2']);
    expect($driver->acknowledgeBatches)->toBe([['warehouse-1', 'warehouse-2']]);
    expect($driver->releaseBatches)->toBe([['billing-late-1', 'billing-late-2']]);
    expect($driver->closed)->toBeTrue();
});

test('stops gracefully when the continuation callback returns false', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'sync');
    $driver = new RuntimeDriver;
    $driver->batches = [
        'warehouse-orders' => [[runtimeDelivery('warehouse-1')]],
    ];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');

    $shouldContinue = true;
    Event::listen(JobProcessed::class, static function () use (&$shouldContinue): void {
        $shouldContinue = false;
    });

    // --- Act ---
    app(SubscriptionConsumer::class)->consume(
        ['warehouse-orders'],
        shouldContinue: static function () use (&$shouldContinue): bool {
            return $shouldContinue;
        },
    );

    // --- Assert ---
    expect(array_map(
        static fn (Message $message): string => $message->payload['reference'],
        RecordingMessageHandler::$messages,
    ))->toBe(['warehouse-1']);
    expect($driver->acknowledged)->toBe(['warehouse-1']);
    expect($driver->closed)->toBeTrue();
});

test('does not report recovery when a subsequent poll hangs for sixty seconds before failing', function (): void {
    // --- Arrange ---
    Log::spy();
    $driver = new RuntimeDriver;
    $driver->receiveFailures['warehouse-orders'] = [
        new RuntimeException('Initial failure.'),
    ];
    $driver->batches['warehouse-orders'] = [
        [],
        [runtimeDelivery('warehouse-recovered')],
    ];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');

    $consumer = app(ClockedSubscriptionConsumer::class);
    $consumer->clock = 0.0;
    $receiveStarts = [];
    $step = 0;
    $driver->onReceive = static function () use ($consumer, &$receiveStarts): void {
        $receiveStarts[] = $consumer->clock;
    };
    $driver->onWait = static function () use ($driver, $consumer, &$step): void {
        $step++;

        match ($step) {
            1, 3, 8, 9 => null,
            2 => $consumer->clock = 1.0,
            4 => [
                $consumer->clock = 61.0,
                $driver->receiveFailures['warehouse-orders'][] = new UnexpectedValueException('Second poll hung timeout.'),
                $driver->holdNextOperation = true,
            ],
            5 => $driver->holdNextOperation = false,
            6 => $consumer->clock = 62.0,
            7 => $consumer->clock = 66.0,
            default => throw new RuntimeException("Unexpected wait step [$step]."),
        };
    };
    Event::listen(JobProcessed::class, $consumer->stop(...));

    // --- Act ---
    $consumer->consume(['warehouse-orders']);

    // --- Assert ---
    expect($receiveStarts)->toBe([0.0, 1.0, 1.0, 66.0]);
    expect($this->consumerFailures)->toHaveCount(2);
    Log::shouldNotHaveReceived('notice');
});

test('logs recovery and resets backoff only sixty seconds after a receive completes', function (): void {
    // --- Arrange ---
    $recoveryTimes = [];
    $consumer = app(ClockedSubscriptionConsumer::class);
    $consumer->clock = 0.0;
    Log::shouldReceive('notice')
        ->once()
        ->with('Spoolrail subscription recovered.', ['subscription' => 'warehouse-orders'])
        ->andReturnUsing(static function () use ($consumer, &$recoveryTimes): void {
            $recoveryTimes[] = $consumer->clock;
        });

    $driver = new RuntimeDriver;
    $driver->receiveFailures['warehouse-orders'] = [
        new RuntimeException('Initial failure.'),
    ];
    $driver->batches['warehouse-orders'] = [[], [], [runtimeDelivery('warehouse-done')]];
    registerRuntimeDriver($driver);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('runtime');

    $receiveStarts = [];
    $step = 0;
    $driver->onReceive = static function () use ($consumer, &$receiveStarts): void {
        $receiveStarts[] = $consumer->clock;
    };
    $driver->onWait = static function () use ($driver, $consumer, &$step): void {
        $step++;

        match ($step) {
            1, 8, 9 => null,
            2 => $consumer->clock = 1.0,
            3 => $consumer->clock = 61.0,
            4 => $consumer->clock = 121.0,
            5 => $driver->receiveFailures['warehouse-orders'][] = new RuntimeException('Failure after recovery.'),
            6 => $consumer->clock = 122.0,
            7 => $consumer->clock = 126.0,
            default => throw new RuntimeException("Unexpected wait step [$step]."),
        };
    };
    Event::listen(JobProcessed::class, $consumer->stop(...));

    // --- Act ---
    $consumer->consume(['warehouse-orders']);

    // --- Assert ---
    expect($recoveryTimes)->toBe([121.0]);
    expect($receiveStarts)->toBe([0.0, 1.0, 61.0, 121.0, 122.0]);
});

/** @implements Driver<string> */
class RuntimeDriver implements CanClose, CanWaitForConsumerIo, Driver
{
    /** @var array<string, list<list<Delivery<string>>>> */
    public array $batches = [];

    /** @var list<string> */
    public array $acknowledged = [];

    /** @var list<string> */
    public array $released = [];

    /** @var list<string> */
    public array $events = [];

    /** @var array<string, list<Throwable>> */
    public array $receiveFailures = [];

    /** @var array<string, Throwable> */
    public array $acknowledgmentFailures = [];

    /** @var array<string, Throwable> */
    public array $releaseFailures = [];

    /** @var list<string> */
    public array $cancelledReceives = [];

    public int $maximumPendingReceives = 0;

    public bool $closed = false;

    public int $closeCount = 0;

    public ?Throwable $closeFailure = null;

    public bool $settlementsBeforeReceives = false;

    public ?Throwable $reactorFailure = null;

    /** @var (Closure(): void)|null */
    public ?Closure $onReceive = null;

    /** @var (Closure(): void)|null */
    public ?Closure $onWait = null;

    public bool $holdNextOperation = false;

    /** @var array<string, array{Closure, Closure}> */
    private array $receives = [];

    /** @var list<string|Closure> */
    protected array $operations = [];

    public function publish(
        string $topic,
        string $body,
        array $headers,
        ?string $orderingKey = null,
    ): void {}

    public function receive(
        string $subscription,
        Closure $received,
        Closure $fail,
    ): void {
        if ($this->onReceive instanceof Closure) {
            ($this->onReceive)();
        }

        $this->events[] = "receive:$subscription";
        $this->receives[$subscription] = [$received, $fail];
        $this->operations[] = $subscription;
        $this->maximumPendingReceives = max(
            $this->maximumPendingReceives,
            count($this->receives),
        );
    }

    public function acknowledge(
        mixed $receipt,
        Closure $acknowledged,
        Closure $fail,
    ): void {
        $this->events[] = "acknowledge:$receipt";
        $this->operations[] = function () use ($receipt, $acknowledged, $fail): void {
            if (($exception = $this->acknowledgmentFailures[$receipt] ?? null) instanceof Throwable) {
                unset($this->acknowledgmentFailures[$receipt]);
                $fail($exception);

                return;
            }

            $this->events[] = "acknowledged:$receipt";
            $this->acknowledged[] = $receipt;
            $acknowledged();
        };
    }

    public function release(
        mixed $receipt,
        Closure $released,
        Closure $fail,
    ): void {
        $this->events[] = "release:$receipt";
        $this->operations[] = function () use ($receipt, $released, $fail): void {
            if (($exception = $this->releaseFailures[$receipt] ?? null) instanceof Throwable) {
                unset($this->releaseFailures[$receipt]);
                $fail($exception);

                return;
            }

            $this->events[] = "released:$receipt";
            $this->released[] = $receipt;
            $released();
        };
    }

    public function waitForConsumerIo(): void
    {
        if ($this->onWait instanceof Closure) {
            ($this->onWait)();
        }

        if ($this->holdNextOperation) {
            return;
        }

        $this->runNextOperation();
    }

    protected function runNextOperation(): void
    {
        if ($this->reactorFailure instanceof Throwable) {
            throw $this->reactorFailure;
        }

        if ($this->settlementsBeforeReceives) {
            foreach ($this->operations as $index => $operation) {
                if (! $operation instanceof Closure) {
                    continue;
                }

                unset($this->operations[$index]);
                $this->operations = array_values($this->operations);
                $operation();

                return;
            }
        }

        $operation = array_shift($this->operations);

        if ($operation instanceof Closure) {
            $operation();

            return;
        }

        if (! is_string($operation)) {
            return;
        }

        [$received, $fail] = $this->receives[$operation];
        unset($this->receives[$operation]);

        $failures = $this->receiveFailures[$operation] ?? [];

        if (($exception = array_shift($failures)) instanceof Throwable) {
            $this->receiveFailures[$operation] = $failures;
            $fail($exception);

            return;
        }

        $received(array_shift($this->batches[$operation]) ?? []);
    }

    public function close(): void
    {
        $this->closed = true;
        $this->closeCount++;
        $this->cancelledReceives = array_keys($this->receives);
        $this->receives = [];
        $this->operations = [];

        if ($this->closeFailure instanceof Throwable) {
            throw $this->closeFailure;
        }
    }
}

/** @implements Driver<string> */
class SynchronousRuntimeDriver implements CanClose, Driver
{
    /** @var array<string, list<list<Delivery<string>>>> */
    public array $batches = [];

    /** @var list<string> */
    public array $acknowledged = [];

    public bool $closed = false;

    public function publish(
        string $topic,
        string $body,
        array $headers,
        ?string $orderingKey = null,
    ): void {}

    public function receive(
        string $subscription,
        Closure $received,
        Closure $fail,
    ): void {
        $received(array_shift($this->batches[$subscription]) ?? []);
    }

    public function acknowledge(
        mixed $receipt,
        Closure $acknowledged,
        Closure $fail,
    ): void {
        $this->acknowledged[] = $receipt;
        $acknowledged();
    }

    public function release(
        mixed $receipt,
        Closure $released,
        Closure $fail,
    ): void {
        $released();
    }

    public function close(): void
    {
        $this->closed = true;
    }
}

/**
 * @implements CanBatchSettlement<string>
 */
class BatchingRuntimeDriver extends RuntimeDriver implements CanBatchSettlement
{
    /** @var positive-int */
    public int $batchSize = 10;

    /** @var list<list<string>> */
    public array $acknowledgeBatches = [];

    /** @var list<list<string>> */
    public array $releaseBatches = [];

    /** @var list<array{0: list<string>, 1: ?Throwable}> */
    public array $batchAcknowledgmentOutcomes = [];

    /** @var list<Throwable> */
    public array $batchReleaseFailures = [];

    public bool $deliverReceivesTogether = false;

    public function settlementBatchSize(): int
    {
        return $this->batchSize;
    }

    /**
     * @param  non-empty-list<string>  $receipts
     */
    public function acknowledgeBatch(array $receipts, Closure $settled): void
    {
        $this->acknowledgeBatches[] = $receipts;
        $label = implode(',', $receipts);
        $this->events[] = "acknowledgeBatch:$label";

        $this->operations[] = function () use ($receipts, $label, $settled): void {
            $outcome = array_shift($this->batchAcknowledgmentOutcomes);

            if ($outcome !== null) {
                [$confirmedReceipts, $failure] = $outcome;
                $confirmed = array_values(array_filter(
                    $receipts,
                    static fn (string $receipt): bool => in_array($receipt, $confirmedReceipts, true),
                ));
                $this->events[] = "acknowledgedBatchFailed:$label";
                $settled($confirmed, $failure);

                return;
            }

            $this->events[] = "acknowledgedBatch:$label";
            $settled($receipts, null);
        };
    }

    /**
     * @param  non-empty-list<string>  $receipts
     */
    public function releaseBatch(array $receipts, Closure $released, Closure $fail): void
    {
        $this->releaseBatches[] = $receipts;
        $label = implode(',', $receipts);
        $this->events[] = "releaseBatch:$label";

        $this->operations[] = function () use ($label, $released, $fail): void {
            if (($failure = array_shift($this->batchReleaseFailures)) instanceof Throwable) {
                $this->events[] = "releaseBatchFailed:$label";
                $fail($failure);

                return;
            }

            $this->events[] = "releasedBatch:$label";
            $released();
        };
    }

    #[Override]
    protected function runNextOperation(): void
    {
        if ($this->deliverReceivesTogether && isset($this->operations[0]) && is_string($this->operations[0])) {
            while (isset($this->operations[0]) && is_string($this->operations[0])) {
                parent::runNextOperation();
            }

            return;
        }

        parent::runNextOperation();
    }
}

class ClockedSubscriptionConsumer extends SubscriptionConsumer
{
    public float $clock = 0.0;

    #[Override]
    protected function now(): float
    {
        return $this->clock;
    }
}

class AdvancingSubscriptionConsumer extends SubscriptionConsumer
{
    private float $time = 0;

    #[Override]
    protected function now(): float
    {
        return $this->time++;
    }
}

/** @param  Driver<covariant mixed>  $driver */
function registerRuntimeDriver(Driver $driver): void
{
    Spoolrail::extend(
        'runtime',
        static fn (Application $_app, array $_config, string $_connection): Driver => $driver,
    );
}

/** @return Delivery<string> */
function runtimeDelivery(string $reference): Delivery
{
    $message = Message::make('order.created', ['reference' => $reference])
        ->withPublishedAt(CarbonImmutable::parse('2026-08-28T12:00:00Z'));

    return new Delivery(
        body: (new MessageEnvelope)->encode($message),
        receipt: $reference,
    );
}
