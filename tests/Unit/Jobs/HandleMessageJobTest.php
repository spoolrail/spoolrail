<?php

declare(strict_types=1);

use Carbon\CarbonImmutable;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Contracts\Queue\Factory as QueueFactory;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Queue\Attributes\RetryFor;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Schema;
use Mockery\MockInterface;
use Spoolrail\Spoolrail\Contracts\MessageHandler;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Jobs\HandleMessageJob;
use Spoolrail\Spoolrail\Jobs\HandlerQueuePolicy;
use Spoolrail\Spoolrail\Message;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionRegistry;
use Spoolrail\Spoolrail\Tests\Fixtures\RecordingMessageHandler;
use Spoolrail\Spoolrail\TransportContext;

test('uses the handler currently registered for its subscription when executed', function (): void {
    // --- Arrange ---
    $message = Message::make('order.created', ['reference' => 'A-42'])
        ->withPublishedAt(CarbonImmutable::parse('2026-07-15 14:23:08.417 UTC'))
        ->withTransport(new TransportContext(
            driver: 'array',
            connectionName: 'array',
            topic: 'orders',
            subscription: 'warehouse-orders',
            headers: [],
        ));
    $job = new HandleMessageJob($message);

    $handled = null;
    $currentHandler = createNamedMessageHandlerMock('HandleMessageJobCurrentHandler');
    $currentHandler->shouldReceive('handle')
        ->once()
        ->andReturnUsing(function (Message $message) use (&$handled): void {
            $handled = $message;
        });
    app()->instance($currentHandler::class, $currentHandler);

    $decoyHandler = createNamedMessageHandlerMock('HandleMessageJobDecoyHandler');
    $decoyHandler->allows('handle');
    app()->instance($decoyHandler::class, $decoyHandler);

    $subscriptions = new SubscriptionRegistry;
    $subscriptions->subscribe('returns', 'warehouse-returns', $decoyHandler::class);
    $subscriptions->subscribe('orders', 'warehouse-orders', $currentHandler::class);

    // --- Act ---
    $job->handle($subscriptions, app());

    // --- Assert ---
    expect($handled)->toEqual($message);
    $decoyHandler->shouldNotHaveReceived('handle');
});

test('fails when its subscription is no longer registered at execution', function (): void {
    $job = new HandleMessageJob(
        Message::make('order.created', [])->withTransport(new TransportContext(
            driver: 'array',
            connectionName: 'array',
            topic: 'orders',
            subscription: 'removed-subscription',
            headers: [],
        )),
    );
    $subscriptions = new SubscriptionRegistry;

    expect(fn () => $job->handle($subscriptions, app()))
        ->toThrow(ConfigurationException::class);
});

test('uses a newly resolved current handler for its failure callback', function (): void {
    // --- Arrange ---
    RecordingMessageHandler::reset();

    $message = Message::make('order.created', ['reference' => 'A-42'])
        ->withTransport(new TransportContext(
            driver: 'array',
            connectionName: 'array',
            topic: 'orders',
            subscription: 'warehouse-orders',
            headers: [],
        ));
    $failure = new RuntimeException('Handler failed.');
    $job = new HandleMessageJob($message);
    $resolutions = 0;

    app()->bind(RecordingMessageHandler::class, function () use (&$resolutions): RecordingMessageHandler {
        $resolutions++;

        return new RecordingMessageHandler;
    });

    $subscriptions = new SubscriptionRegistry;
    $subscriptions
        ->subscribe('orders', 'warehouse-orders-v2', RecordingMessageHandler::class)
        ->drainMessagesQueuedFor('warehouse-orders');
    app()->instance(SubscriptionRegistry::class, $subscriptions);

    $job->handle($subscriptions, app());

    // --- Act ---
    $job->failed($failure);

    // --- Assert ---
    expect($resolutions)->toBe(2);

    expect(RecordingMessageHandler::$messages)->toBe([$message]);
    expect(RecordingMessageHandler::$failedMessages)->toBe([$message]);
    expect(RecordingMessageHandler::$failureCauses)->toBe([$failure]);
    expect(RecordingMessageHandler::$failedAfterHandling)->toBe([false]);
});

test('does not resolve a handler without a failure callback', function (): void {
    // --- Arrange ---
    $message = Message::make('order.created', [])
        ->withTransport(new TransportContext(
            driver: 'array',
            connectionName: 'array',
            topic: 'orders',
            subscription: 'warehouse-orders',
            headers: [],
        ));
    $job = new HandleMessageJob($message);
    $handler = createNamedMessageHandlerMock('HandleMessageJobWithoutFailureCallback');

    $subscriptions = new SubscriptionRegistry;
    $subscriptions->subscribe('orders', 'warehouse-orders', $handler::class);
    app()->instance(SubscriptionRegistry::class, $subscriptions);

    $resolutions = 0;
    app()->bind($handler::class, function () use (&$resolutions, $handler): MessageHandler {
        $resolutions++;

        return $handler;
    });

    // --- Act ---
    $job->failed(new RuntimeException('Handler failed.'));

    // --- Assert ---
    expect($resolutions)->toBe(0);
});

test('propagates handler resolution failures from its failure callback', function (): void {
    // --- Arrange ---
    $message = Message::make('order.created', [])
        ->withTransport(new TransportContext(
            driver: 'array',
            connectionName: 'array',
            topic: 'orders',
            subscription: 'warehouse-orders',
            headers: [],
        ));
    $job = new HandleMessageJob($message);
    $resolutionFailure = new RuntimeException('Could not resolve handler.');
    $caughtFailure = null;

    app()->bind(
        RecordingMessageHandler::class,
        fn (): never => throw $resolutionFailure,
    );

    $subscriptions = new SubscriptionRegistry;
    $subscriptions->subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class);
    app()->instance(SubscriptionRegistry::class, $subscriptions);

    // --- Act ---
    try {
        $job->failed(new RuntimeException('Handler failed.'));
    } catch (Throwable $exception) {
        $caughtFailure = $exception;
    }

    // --- Assert ---
    expect($caughtFailure)->toBe($resolutionFailure);
});

test('retains transport context when the universal job is serialized', function (): void {
    // --- Arrange ---
    $transport = new TransportContext(
        driver: 'snssqs',
        connectionName: 'snssqs',
        topic: 'orders',
        subscription: 'warehouse-orders',
        headers: [
            'correlation-id' => 'A-42',
            'transport-added' => 7,
        ],
        redelivered: true,
        orderingKey: 'order:42',
    );
    $message = Message::make('order.created', ['reference' => 'A-42'])
        ->withPublishedAt(CarbonImmutable::parse('2026-07-15 14:23:08.417 UTC'))
        ->withTransport($transport);
    $job = new HandleMessageJob($message);

    // --- Act ---
    $restored = unserialize(serialize($job));

    // --- Assert ---
    expect($restored)->toBeInstanceOf(HandleMessageJob::class);
    expect($restored->message->transport)->toEqual($transport);
    expect($restored->message->transport)->not->toBe($transport);
});

test('uses the current handler class as its display name', function (): void {
    // --- Arrange ---
    $message = Message::make('order.created', [])
        ->withTransport(new TransportContext(
            driver: 'array',
            connectionName: 'array',
            topic: 'orders',
            subscription: 'warehouse-orders',
            headers: [],
        ));
    $job = new HandleMessageJob($message);

    $subscriptions = new SubscriptionRegistry;
    $subscriptions
        ->subscribe('orders', 'warehouse-orders-v2', RecordingMessageHandler::class)
        ->drainMessagesQueuedFor('warehouse-orders');
    app()->instance(SubscriptionRegistry::class, $subscriptions);

    // --- Act & Assert ---
    expect($job->displayName())->toBe(RecordingMessageHandler::class);
});

test('falls back to its own class name when its subscription is no longer registered', function (): void {
    // --- Arrange ---
    $job = new HandleMessageJob(
        Message::make('order.created', [])->withTransport(new TransportContext(
            driver: 'array',
            connectionName: 'array',
            topic: 'orders',
            subscription: 'removed-subscription',
            headers: [],
        )),
    );
    app()->instance(SubscriptionRegistry::class, new SubscriptionRegistry);

    // --- Act & Assert ---
    expect($job->displayName())->toBe(HandleMessageJob::class);
});

test('returns default subscription topic and message type tags when the handler defines none', function (): void {
    // --- Arrange ---
    RecordingMessageHandler::reset();

    $job = new HandleMessageJob(
        Message::make('order.created', [])->withTransport(new TransportContext(
            driver: 'array',
            connectionName: 'array',
            topic: 'orders',
            subscription: 'warehouse-orders',
            headers: [],
        )),
    );

    $subscriptions = new SubscriptionRegistry;
    $subscriptions->subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class);
    app()->instance(SubscriptionRegistry::class, $subscriptions);

    // --- Act & Assert ---
    expect($job->tags())->toBe([
        'spoolrail:subscription:warehouse-orders',
        'spoolrail:topic:orders',
        'spoolrail:type:order.created',
    ]);
    expect(RecordingMessageHandler::$constructions)->toBe(0);
});

test('returns default tags when its subscription is no longer registered', function (): void {
    // --- Arrange ---
    $job = new HandleMessageJob(
        Message::make('order.created', [])->withTransport(new TransportContext(
            driver: 'array',
            connectionName: 'array',
            topic: 'orders',
            subscription: 'removed-subscription',
            headers: [],
        )),
    );
    app()->instance(SubscriptionRegistry::class, new SubscriptionRegistry);

    // --- Act & Assert ---
    expect($job->tags())->toBe([
        'spoolrail:subscription:removed-subscription',
        'spoolrail:topic:orders',
        'spoolrail:type:order.created',
    ]);
});

test('merges deduplicated handler tags without constructing the handler', function (): void {
    // --- Arrange ---
    $handler = new class extends RecordingMessageHandler
    {
        /** @return array<array-key, string> */
        public function tags(Message $message): array
        {
            return [
                'order' => 'order:'.$message->payload['order_id'],
                'duplicate_default' => 'spoolrail:topic:orders',
                'duplicate_custom' => 'order:'.$message->payload['order_id'],
            ];
        }
    };
    RecordingMessageHandler::reset();

    $job = new HandleMessageJob(
        Message::make('order.created', ['order_id' => 42])->withTransport(new TransportContext(
            driver: 'array',
            connectionName: 'array',
            topic: 'orders',
            subscription: 'warehouse-orders',
            headers: [],
        )),
    );

    $subscriptions = new SubscriptionRegistry;
    $subscriptions
        ->subscribe('orders', 'warehouse-orders-v2', $handler::class)
        ->drainMessagesQueuedFor('warehouse-orders');
    app()->instance(SubscriptionRegistry::class, $subscriptions);

    // --- Act & Assert ---
    expect($job->tags())->toBe([
        'spoolrail:subscription:warehouse-orders',
        'spoolrail:topic:orders',
        'spoolrail:type:order.created',
        'order:42',
    ]);
    expect(RecordingMessageHandler::$constructions)->toBe(0);
});

test('reports handler tag failures and falls back to default tags', function (): void {
    // --- Arrange ---
    $failure = new RuntimeException('Order ID missing.');
    $handler = new class($failure) implements MessageHandler
    {
        public static ?Throwable $failure = null;

        public function __construct(Throwable $failure)
        {
            self::$failure = $failure;
        }

        public function handle(Message $message): void {}

        /** @return list<string> */
        public function tags(Message $message): array
        {
            throw self::$failure ?? new RuntimeException('Missing failure.');
        }
    };

    $reported = [];
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldReceive('report')
        ->once()
        ->andReturnUsing(function (Throwable $exception) use (&$reported): void {
            $reported[] = $exception;
        });
    app()->instance(ExceptionHandler::class, $exceptions);

    $job = new HandleMessageJob(
        Message::make('order.created', [])->withTransport(new TransportContext(
            driver: 'array',
            connectionName: 'array',
            topic: 'orders',
            subscription: 'warehouse-orders',
            headers: [],
        )),
    );

    $subscriptions = new SubscriptionRegistry;
    $subscriptions->subscribe('orders', 'warehouse-orders', $handler::class);
    app()->instance(SubscriptionRegistry::class, $subscriptions);

    // --- Act ---
    $tags = $job->tags();

    // --- Assert ---
    expect($tags)->toBe([
        'spoolrail:subscription:warehouse-orders',
        'spoolrail:topic:orders',
        'spoolrail:type:order.created',
    ]);
    expect($reported)->toBe([$failure]);
});

test('refreshes the handler retry deadline when a failed job is retried through queue:retry', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'database');
    config()->set('queue.failed.driver', 'database-uuids');
    config()->set('queue.failed.database', 'testing');

    Schema::connection('testing')->create('jobs', function (Blueprint $blueprint): void {
        $blueprint->id();
        $blueprint->string('queue')->index();
        $blueprint->longText('payload');
        $blueprint->unsignedTinyInteger('attempts');
        $blueprint->unsignedInteger('reserved_at')->nullable();
        $blueprint->unsignedInteger('available_at');
        $blueprint->unsignedInteger('created_at');
    });
    Schema::connection('testing')->create('failed_jobs', function (Blueprint $blueprint): void {
        $blueprint->id();
        $blueprint->string('uuid')->unique();
        $blueprint->text('connection');
        $blueprint->text('queue');
        $blueprint->longText('payload');
        $blueprint->longText('exception');
        $blueprint->timestamp('failed_at')->useCurrent();
    });

    $handler = new class extends RecordingMessageHandler
    {
        public function retryUntil(): DateTimeInterface
        {
            return now()->addMinutes(5);
        }
    };
    RecordingMessageHandler::reset();

    $subscriptions = new SubscriptionRegistry;
    $subscriptions->subscribe('orders', 'warehouse-orders', $handler::class);
    app()->instance(SubscriptionRegistry::class, $subscriptions);

    $this->travelTo(CarbonImmutable::parse('2026-07-15 12:00:00 UTC'));

    $job = new HandleMessageJob(
        Message::make('order.created', ['reference' => 'A-42'])->withTransport(new TransportContext(
            driver: 'array',
            connectionName: 'array',
            topic: 'orders',
            subscription: 'warehouse-orders',
            headers: [],
        )),
    );
    (new HandlerQueuePolicy)->apply($handler::class, $job);

    app(QueueFactory::class)->connection('database')->push($job);

    $initialRow = DB::connection('testing')->table('jobs')->first();
    expect($initialRow)->not->toBeNull();
    $initialPayload = json_decode((string) $initialRow->payload, true, 512, JSON_THROW_ON_ERROR);
    expect($initialPayload['retryUntil'])->toBe(CarbonImmutable::parse('2026-07-15 12:05:00 UTC')->getTimestamp());

    DB::connection('testing')->table('jobs')->delete();
    $failedId = app('queue.failer')->log(
        'database',
        'default',
        (string) $initialRow->payload,
        new RuntimeException('Temporary failure.'),
    );

    $this->travelTo(CarbonImmutable::parse('2026-07-15 12:10:00 UTC'));

    // --- Act ---
    $this->artisan('queue:retry', ['id' => [$failedId]])->assertSuccessful();

    // --- Assert ---
    $retriedRow = DB::connection('testing')->table('jobs')->first();
    expect($retriedRow)->not->toBeNull();
    $retriedPayload = json_decode((string) $retriedRow->payload, true, 512, JSON_THROW_ON_ERROR);
    expect($retriedPayload['retryUntil'])->toBe(CarbonImmutable::parse('2026-07-15 12:15:00 UTC')->getTimestamp());
    expect(RecordingMessageHandler::$constructions)->toBe(0);
});

test('refreshes the RetryFor attribute retry deadline when a failed job is retried through queue:retry', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'database');
    config()->set('queue.failed.driver', 'database-uuids');
    config()->set('queue.failed.database', 'testing');

    Schema::connection('testing')->create('jobs', function (Blueprint $blueprint): void {
        $blueprint->id();
        $blueprint->string('queue')->index();
        $blueprint->longText('payload');
        $blueprint->unsignedTinyInteger('attempts');
        $blueprint->unsignedInteger('reserved_at')->nullable();
        $blueprint->unsignedInteger('available_at');
        $blueprint->unsignedInteger('created_at');
    });
    Schema::connection('testing')->create('failed_jobs', function (Blueprint $blueprint): void {
        $blueprint->id();
        $blueprint->string('uuid')->unique();
        $blueprint->text('connection');
        $blueprint->text('queue');
        $blueprint->longText('payload');
        $blueprint->longText('exception');
        $blueprint->timestamp('failed_at')->useCurrent();
    });

    $handler = new #[RetryFor(minutes: 5)] class extends RecordingMessageHandler {};
    RecordingMessageHandler::reset();

    $subscriptions = new SubscriptionRegistry;
    $subscriptions->subscribe('orders', 'warehouse-orders', $handler::class);
    app()->instance(SubscriptionRegistry::class, $subscriptions);

    $this->travelTo(CarbonImmutable::parse('2026-07-15 12:00:00 UTC'));

    $job = new HandleMessageJob(
        Message::make('order.created', ['reference' => 'A-42'])->withTransport(new TransportContext(
            driver: 'array',
            connectionName: 'array',
            topic: 'orders',
            subscription: 'warehouse-orders',
            headers: [],
        )),
    );
    (new HandlerQueuePolicy)->apply($handler::class, $job);

    app(QueueFactory::class)->connection('database')->push($job);

    $initialRow = DB::connection('testing')->table('jobs')->first();
    expect($initialRow)->not->toBeNull();
    $initialPayload = json_decode((string) $initialRow->payload, true, 512, JSON_THROW_ON_ERROR);
    expect($initialPayload['retryUntil'])->toBe(CarbonImmutable::parse('2026-07-15 12:05:00 UTC')->getTimestamp());

    DB::connection('testing')->table('jobs')->delete();
    $failedId = app('queue.failer')->log(
        'database',
        'default',
        (string) $initialRow->payload,
        new RuntimeException('Temporary failure.'),
    );

    $this->travelTo(CarbonImmutable::parse('2026-07-15 12:10:00 UTC'));

    // --- Act ---
    $this->artisan('queue:retry', ['id' => [$failedId]])->assertSuccessful();

    // --- Assert ---
    $retriedRow = DB::connection('testing')->table('jobs')->first();
    expect($retriedRow)->not->toBeNull();
    $retriedPayload = json_decode((string) $retriedRow->payload, true, 512, JSON_THROW_ON_ERROR);
    expect($retriedPayload['retryUntil'])->toBe(CarbonImmutable::parse('2026-07-15 12:15:00 UTC')->getTimestamp());
    expect(RecordingMessageHandler::$constructions)->toBe(0);
})->skip(! class_exists(RetryFor::class), 'Laravel Queue policy attributes require Laravel 13.');

test('returns null from retryUntil without constructing the handler when it defines none', function (): void {
    // --- Arrange ---
    RecordingMessageHandler::reset();

    $job = new HandleMessageJob(
        Message::make('order.created', [])->withTransport(new TransportContext(
            driver: 'array',
            connectionName: 'array',
            topic: 'orders',
            subscription: 'warehouse-orders',
            headers: [],
        )),
    );

    $subscriptions = new SubscriptionRegistry;
    $subscriptions->subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class);
    app()->instance(SubscriptionRegistry::class, $subscriptions);

    // --- Act & Assert ---
    expect($job->retryUntil())->toBeNull();
    expect(RecordingMessageHandler::$constructions)->toBe(0);
});

test('returns null from retryUntil when its subscription is no longer registered', function (): void {
    // --- Arrange ---
    $job = new HandleMessageJob(
        Message::make('order.created', [])->withTransport(new TransportContext(
            driver: 'array',
            connectionName: 'array',
            topic: 'orders',
            subscription: 'removed-subscription',
            headers: [],
        )),
    );
    app()->instance(SubscriptionRegistry::class, new SubscriptionRegistry);

    // --- Act & Assert ---
    expect($job->retryUntil())->toBeNull();
});

function createNamedMessageHandlerMock(string $name): MessageHandler&MockInterface
{
    /** @var MessageHandler&MockInterface $handler */
    $handler = Mockery::namedMock($name, MessageHandler::class);

    return $handler;
}
