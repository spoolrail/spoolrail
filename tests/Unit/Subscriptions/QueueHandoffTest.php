<?php

declare(strict_types=1);

use Illuminate\Cache\ArrayLock;
use Illuminate\Cache\ArrayStore;
use Illuminate\Cache\CacheLock;
use Illuminate\Cache\DatabaseStore;
use Illuminate\Cache\MemcachedStore;
use Illuminate\Cache\NoLock;
use Illuminate\Cache\RedisStore;
use Illuminate\Contracts\Cache\Lock;
use Illuminate\Contracts\Cache\LockProvider;
use Illuminate\Contracts\Cache\Repository;
use Illuminate\Contracts\Cache\Store;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Contracts\Queue\Factory as QueueFactory;
use Illuminate\Contracts\Queue\Queue;
use Illuminate\Contracts\Redis\Factory as RedisFactory;
use Illuminate\Database\SQLiteConnection;
use Illuminate\Redis\Connections\Connection as RedisConnection;
use Illuminate\Redis\Connections\PhpRedisConnection;
use Illuminate\Support\Facades\Cache;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Event;
use Illuminate\Support\Facades\Exceptions;
use Spoolrail\Spoolrail\Events\MessageQueued;
use Spoolrail\Spoolrail\Events\MessageQueueing;
use Spoolrail\Spoolrail\Events\MessageQueueingFailed;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Spoolrail\Spoolrail\Message;
use Spoolrail\Spoolrail\Subscriptions\HandoffOutcome;
use Spoolrail\Spoolrail\Subscriptions\QueueHandoff;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionRegistry;
use Spoolrail\Spoolrail\Tests\Concerns\InteractsWithDatabaseQueue;
use Spoolrail\Spoolrail\Tests\Fixtures\RecordingMessageHandler;
use Spoolrail\Spoolrail\TransportContext;

uses(InteractsWithDatabaseQueue::class);

beforeEach(function (): void {
    RecordingMessageHandler::reset();
});

test('rejects a cache store without atomic locks', function (): void {
    $locklessStore = Mockery::mock(Store::class);

    Cache::extend('lockless', fn (): Repository => Cache::repository($locklessStore));
    config()->set('cache.stores.lockless', ['driver' => 'lockless']);
    config()->set('spoolrail.handoff_idempotency.cache_store', 'lockless');

    expect(fn () => app(QueueHandoff::class)->ensureConfigured())
        ->toThrow(
            ConfigurationException::class,
            'Spoolrail Queue handoff idempotency requires a cache store backed by Laravel atomic locks, and the [lockless] cache store is not supported. Configure [spoolrail.handoff_idempotency.cache_store] with a supported store.',
        );
});

test('rejects the non-persistent null cache driver', function (): void {
    config()->set('cache.stores.discard_handoffs', ['driver' => 'null']);
    config()->set('spoolrail.handoff_idempotency.cache_store', 'discard_handoffs');

    expect(fn () => app(QueueHandoff::class)->ensureConfigured())
        ->toThrow(ConfigurationException::class);
});

test('supports a failover cache store backed by a lockable store', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.handoff_idempotency.expiry', 60);
    config()->set('cache.stores.failover_handoffs', ['driver' => 'failover', 'stores' => ['array']]);
    config()->set('spoolrail.handoff_idempotency.cache_store', 'failover_handoffs');

    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $queue = app(QueueFactory::class)->connection('database');
    $handoff = app(QueueHandoff::class);

    // --- Act ---
    $handoff->push($subscription, $message, $queue);
    $duplicateOutcome = $handoff->push($subscription, $message, $queue);
    $queuedBeforeExpiry = DB::connection('testing')->table('jobs')->count();

    $this->travel(61)->seconds();
    $afterExpiryOutcome = $handoff->push($subscription, $message, $queue);

    // --- Assert ---
    expect($duplicateOutcome)->toBe(HandoffOutcome::AlreadyCompleted);
    expect($afterExpiryOutcome)->toBe(HandoffOutcome::Queued);
    expect($queuedBeforeExpiry)->toBe(1);
    expect(DB::connection('testing')->table('jobs')->count())->toBe(2);
});

test('supports a memoized cache store wrapping a lockable store', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.handoff_idempotency.expiry', 60);

    Cache::extend('memoized_handoffs', fn (): Repository => Cache::memo('array'));
    config()->set('cache.stores.memoized_handoffs', ['driver' => 'memoized_handoffs']);
    config()->set('spoolrail.handoff_idempotency.cache_store', 'memoized_handoffs');

    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $queue = app(QueueFactory::class)->connection('database');
    $handoff = app(QueueHandoff::class);

    // --- Act ---
    $handoff->push($subscription, $message, $queue);
    $duplicateOutcome = $handoff->push($subscription, $message, $queue);
    $queuedBeforeExpiry = DB::connection('testing')->table('jobs')->count();

    $this->travel(61)->seconds();
    $afterExpiryOutcome = $handoff->push($subscription, $message, $queue);

    // --- Assert ---
    expect($duplicateOutcome)->toBe(HandoffOutcome::AlreadyCompleted);
    expect($afterExpiryOutcome)->toBe(HandoffOutcome::Queued);
    expect($queuedBeforeExpiry)->toBe(1);
    expect(DB::connection('testing')->table('jobs')->count())->toBe(2);
});

test('rejects a memoized cache store wrapping a lockless store', function (): void {
    $locklessStore = Mockery::mock(Store::class);

    Cache::extend('lockless_inner', fn (): Repository => Cache::repository($locklessStore));
    config()->set('cache.stores.lockless_inner', ['driver' => 'lockless_inner']);
    Cache::extend('memoized_lockless', fn (): Repository => Cache::memo('lockless_inner'));
    config()->set('cache.stores.memoized_lockless', ['driver' => 'memoized_lockless']);
    config()->set('spoolrail.handoff_idempotency.cache_store', 'memoized_lockless');

    expect(fn () => app(QueueHandoff::class)->ensureConfigured())
        ->toThrow(ConfigurationException::class);
});

test('rejects cache locks without ownership inspection', function (): void {
    $store = Mockery::mock(ArrayStore::class)->makePartial();
    $store->shouldReceive('lock')->andReturn(Mockery::mock(Lock::class));

    Cache::extend('contract_only_locks', fn (): Repository => Cache::repository($store));
    config()->set('cache.stores.contract_only_locks', ['driver' => 'contract_only_locks']);
    config()->set('spoolrail.handoff_idempotency.cache_store', 'contract_only_locks');

    expect(fn () => app(QueueHandoff::class)->ensureConfigured())
        ->toThrow(ConfigurationException::class);
});

test('rejects cache stores that return no-op locks', function (): void {
    $store = Mockery::mock(ArrayStore::class)->makePartial();
    $store->shouldReceive('lock')->andReturnUsing(
        static fn (string $name, int $seconds = 0, ?string $owner = null): NoLock => new NoLock($name, $seconds, $owner),
    );

    Cache::extend('noop_locks', fn (): Repository => Cache::repository($store));
    config()->set('cache.stores.noop_locks', ['driver' => 'noop_locks']);
    config()->set('spoolrail.handoff_idempotency.cache_store', 'noop_locks');

    expect(fn () => app(QueueHandoff::class)->ensureConfigured())
        ->toThrow(ConfigurationException::class);
});

test('rejects a non-positive handoff idempotency expiry', function (): void {
    config()->set('spoolrail.handoff_idempotency.expiry', 0);

    expect(fn () => app(QueueHandoff::class)->ensureConfigured())
        ->toThrow(
            ConfigurationException::class,
            'Spoolrail Queue handoff idempotency expiry must be a positive integer.',
        );
});

test('allows the same message to be handed off after Laravel Queue rejects it', function (): void {
    // --- Arrange ---
    $failure = new RuntimeException('Laravel Queue is unavailable.');
    $queue = Mockery::mock(Queue::class);
    $queue->expects('push')->once()->ordered()->andThrow($failure);
    $queue->expects('push')->once()->ordered()->andReturn('queued');

    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = Message::make('order.created', []);
    $handoff = app(QueueHandoff::class);

    // --- Act ---
    $caught = null;

    try {
        $handoff->push($subscription, $message, $queue);
    } catch (Throwable $exception) {
        $caught = $exception;
    }

    $handoff->push($subscription, $message, $queue);

    // --- Assert ---
    expect($caught)->toBe($failure);
});

test('observes a queue push after suppression checks and reports its failing observers', function (): void {
    // --- Arrange ---
    $exceptions = Exceptions::fake();
    $timeline = [];
    $observed = [];
    $queue = Mockery::mock(Queue::class);
    $queue->expects('push')
        ->once()
        ->andReturnUsing(static function () use (&$timeline): string {
            $timeline[] = 'queue push';

            return 'queued';
        });

    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $transport = new TransportContext(
        driver: 'rabbitmq',
        connectionName: 'events',
        topic: 'orders',
        subscription: 'warehouse-order-processing',
        headers: ['traceparent' => '00-trace-span-01'],
    );
    $message = Message::make('order.created', [])->withTransport($transport);

    Event::listen(MessageQueueing::class, static function (MessageQueueing $event) use (&$timeline, &$observed): void {
        $timeline[] = MessageQueueing::class;
        $observed[] = $event;
    });
    Event::listen(MessageQueueing::class, static function (): never {
        throw new RuntimeException('Before observer failed.');
    });
    Event::listen(MessageQueued::class, static function (MessageQueued $event) use (&$timeline, &$observed): void {
        $timeline[] = MessageQueued::class;
        $observed[] = $event;
    });
    Event::listen(MessageQueued::class, static function (): never {
        throw new RuntimeException('Terminal observer failed.');
    });

    // --- Act ---
    app(QueueHandoff::class)->push($subscription, $message, $queue);

    // --- Assert ---
    expect($timeline)->toBe([
        MessageQueueing::class,
        'queue push',
        MessageQueued::class,
    ]);
    expect($observed[0]->message)->toBe($message);
    expect($observed[0]->message->transport)->toBe($transport);
    expect($observed[1]->message)->toBe($message);
    expect(array_map(static fn (Throwable $exception): string => $exception->getMessage(), $exceptions->reported()))->toBe([
        'Before observer failed.',
        'Terminal observer failed.',
    ]);
});

test('reports a queue push failure without allowing its observer to replace it', function (): void {
    // --- Arrange ---
    $events = [];
    $failure = new RuntimeException('Laravel Queue is unavailable.');
    $queue = Mockery::mock(Queue::class);
    $queue->expects('push')->once()->andThrow($failure);
    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = Message::make('order.created', []);

    Event::listen(MessageQueueing::class, static function (MessageQueueing $event) use (&$events): void {
        $events[] = $event;
    });
    Event::listen(MessageQueued::class, static function (MessageQueued $event) use (&$events): void {
        $events[] = $event;
    });
    Event::listen(MessageQueueingFailed::class, static function (MessageQueueingFailed $event) use (&$events): never {
        $events[] = $event;

        throw new RuntimeException('Failure observer failed.');
    });

    // --- Act ---
    $caught = null;

    try {
        app(QueueHandoff::class)->push($subscription, $message, $queue);
    } catch (Throwable $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught)->toBe($failure);
    expect(array_map(static fn (object $event): string => $event::class, $events))->toBe([
        MessageQueueing::class,
        MessageQueueingFailed::class,
    ]);
    expect($events[1]->exception)->toBe($failure);
});

test('reports a job preparation failure before pushing to Laravel Queue', function (): void {
    // --- Arrange ---
    RecordingMessageHandler::$queuePolicyFailuresRemaining = 1;

    $events = [];
    $queue = Mockery::mock(Queue::class);
    $queue->shouldNotReceive('push');
    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = Message::make('order.created', []);

    foreach ([MessageQueueing::class, MessageQueued::class, MessageQueueingFailed::class] as $eventClass) {
        Event::listen($eventClass, static function (object $event) use (&$events): void {
            $events[] = $event;
        });
    }

    // --- Act ---
    $caught = null;

    try {
        app(QueueHandoff::class)->push($subscription, $message, $queue);
    } catch (Throwable $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught)->toBeInstanceOf(RuntimeException::class);
    expect($caught?->getMessage())->toBe('Handler queue policy failed.');
    expect(array_map(static fn (object $event): string => $event::class, $events))->toBe([
        MessageQueueing::class,
        MessageQueueingFailed::class,
    ]);
    expect($events[1]->message)->toBe($message);
    expect($events[1]->exception)->toBe($caught);
});

test('emits no queueing lifecycle for a recently completed handoff', function (): void {
    // --- Arrange ---
    $events = [];
    $queue = Mockery::mock(Queue::class);
    $queue->expects('push')->once()->andReturn('queued');
    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = Message::make('order.created', []);
    $handoff = app(QueueHandoff::class);

    foreach ([MessageQueueing::class, MessageQueued::class, MessageQueueingFailed::class] as $eventClass) {
        Event::listen($eventClass, static function (object $event) use (&$events): void {
            $events[] = $event;
        });
    }

    $handoff->push($subscription, $message, $queue);
    $events = [];

    // --- Act ---
    $handoff->push($subscription, $message, $queue);

    // --- Assert ---
    expect($events)->toBe([]);
});

test('reports completion bookkeeping failure without reclassifying or aborting a queued message', function (): void {
    // --- Arrange ---
    $completionFailuresRemaining = 1;
    $store = Mockery::mock(ArrayStore::class)->makePartial();
    $store->shouldReceive('lock')->andReturnUsing(
        function (string $name, int $seconds, ?string $owner = null) use ($store, &$completionFailuresRemaining): ArrayLock {
            if (str_ends_with($name, ':completed') && $owner !== null && $completionFailuresRemaining > 0) {
                $completionFailuresRemaining--;
                new ArrayLock($store, $name, $seconds, 'interrupted-handoff')->get();
            }

            return new ArrayLock($store, $name, $seconds, $owner);
        },
    );

    Cache::extend('failed_handoff_completion', fn (): Repository => Cache::repository($store));
    config()->set('cache.stores.failed_handoff_completion', ['driver' => 'failed_handoff_completion']);
    config()->set('spoolrail.handoff_idempotency.cache_store', 'failed_handoff_completion');

    $reported = [];
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldReceive('report')->once()->andReturnUsing(static function (Throwable $exception) use (&$reported): void {
        $reported[] = $exception;
    });
    app()->instance(ExceptionHandler::class, $exceptions);

    $events = [];
    $queue = Mockery::mock(Queue::class);
    $queue->expects('push')->once()->andReturn('queued');
    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = Message::make('order.created', []);

    foreach ([MessageQueueing::class, MessageQueued::class, MessageQueueingFailed::class] as $eventClass) {
        Event::listen($eventClass, static function (object $event) use (&$events): void {
            $events[] = $event;
        });
    }

    // --- Act ---
    app(QueueHandoff::class)->push($subscription, $message, $queue);

    // --- Assert ---
    expect($reported)->toHaveCount(1);
    expect($reported[0])->toBeInstanceOf(ConsumerException::class);
    expect(array_map(static fn (object $event): string => $event::class, $events))->toBe([
        MessageQueueing::class,
        MessageQueued::class,
    ]);
});

test('reports a store exception during completion retention and isolates reporter failures', function (): void {
    // --- Arrange ---
    $storeFailure = new RuntimeException('Redis disconnected.');
    $store = Mockery::mock(ArrayStore::class)->makePartial();
    $store->shouldReceive('lock')->andReturnUsing(
        static function (string $name, int $seconds = 0, ?string $owner = null) use ($store, $storeFailure): ArrayLock {
            if (! str_ends_with($name, ':completed') || $owner === null) {
                return new ArrayLock($store, $name, $seconds, $owner);
            }

            return new class($store, $name, $seconds, $owner, $storeFailure) extends ArrayLock
            {
                public function __construct(
                    ArrayStore $store,
                    string $name,
                    int $seconds,
                    ?string $owner,
                    private RuntimeException $failure,
                ) {
                    parent::__construct($store, $name, $seconds, $owner);
                }

                public function acquire(): bool
                {
                    throw $this->failure;
                }
            };
        },
    );

    Cache::extend('throwing_handoff_completion', fn (): Repository => Cache::repository($store));
    config()->set('cache.stores.throwing_handoff_completion', ['driver' => 'throwing_handoff_completion']);
    config()->set('spoolrail.handoff_idempotency.cache_store', 'throwing_handoff_completion');

    $reported = [];
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldReceive('report')->once()->andReturnUsing(static function (Throwable $exception) use (&$reported): never {
        $reported[] = $exception;

        throw new RuntimeException('Reporter failed.');
    });
    app()->instance(ExceptionHandler::class, $exceptions);

    $events = [];
    $queue = Mockery::mock(Queue::class);
    $queue->expects('push')->once()->andReturn('queued');
    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = Message::make('order.created', []);

    foreach ([MessageQueueing::class, MessageQueued::class, MessageQueueingFailed::class] as $eventClass) {
        Event::listen($eventClass, static function (object $event) use (&$events): void {
            $events[] = $event;
        });
    }

    // --- Act ---
    app(QueueHandoff::class)->push($subscription, $message, $queue);

    // --- Assert ---
    expect($reported)->toHaveCount(1);
    expect($reported[0])->toBeInstanceOf(ConsumerException::class);
    expect($reported[0]->getPrevious())->toBe($storeFailure);
    expect(array_map(static fn (object $event): string => $event::class, $events))->toBe([
        MessageQueueing::class,
        MessageQueued::class,
    ]);
});

test('throttles completion lock retention failures across distinct messages for the same subscription and cause', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.exception_cooldown', 60);

    $store = Mockery::mock(ArrayStore::class)->makePartial();
    $store->shouldReceive('lock')->andReturnUsing(
        static function (string $name, int $seconds = 0, ?string $owner = null) use ($store): ArrayLock {
            if (! str_ends_with($name, ':completed') || $owner === null) {
                return new ArrayLock($store, $name, $seconds, $owner);
            }

            return new class($store, $name, $seconds, $owner) extends ArrayLock
            {
                public function acquire(): bool
                {
                    throw new RuntimeException('Redis disconnected.');
                }
            };
        },
    );

    Cache::extend('throttled_handoff_completion', fn (): Repository => Cache::repository($store));
    config()->set('cache.stores.throttled_handoff_completion', ['driver' => 'throttled_handoff_completion']);
    config()->set('spoolrail.handoff_idempotency.cache_store', 'throttled_handoff_completion');

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->expects('report')->once()->with(Mockery::type(ConsumerException::class));
    app()->instance(ExceptionHandler::class, $exceptions);

    $queue = Mockery::mock(Queue::class);
    $queue->expects('push')->twice()->andReturn('queued');
    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $handoff = app(QueueHandoff::class);

    // --- Act ---
    $first = $handoff->push($subscription, Message::make('order.created', ['id' => 1]), $queue);
    $second = $handoff->push($subscription, Message::make('order.created', ['id' => 2]), $queue);

    // --- Assert ---
    expect($first)->toBe(HandoffOutcome::Queued);
    expect($second)->toBe(HandoffOutcome::Queued);
});

test('accepts a handoff after a contended attempt lock expires', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.handoff_idempotency.expiry', 60);

    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $queue = app(QueueFactory::class)->connection('database');
    $handoff = app(QueueHandoff::class);

    Cache::lock(queueHandoffKey($message, $subscription->name()).':attempt', 60)->get();

    // --- Act ---
    $outcomeWhileLocked = $handoff->push($subscription, $message, $queue);
    $queuedWhileLocked = DB::connection('testing')->table('jobs')->count();

    $this->travel(61)->seconds();
    $outcomeAfterExpiry = $handoff->push($subscription, $message, $queue);

    // --- Assert ---
    expect($outcomeWhileLocked)->toBe(HandoffOutcome::InProgress);
    expect($queuedWhileLocked)->toBe(0);
    expect($outcomeAfterExpiry)->toBe(HandoffOutcome::Queued);
    expect(DB::connection('testing')->table('jobs')->count())->toBe(1);
});

test('queues the message again after its completion lock expires', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.handoff_idempotency.expiry', 60);

    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $queue = app(QueueFactory::class)->connection('database');
    $handoff = app(QueueHandoff::class);
    $handoff->push($subscription, $message, $queue);

    $this->travel(61)->seconds();

    // --- Act ---
    $handoff->push($subscription, $message, $queue);

    // --- Assert ---
    expect(DB::connection('testing')->table('jobs')->count())->toBe(2);
});

test('rejects a completion lock with an unknown owner', function (): void {
    // --- Arrange ---
    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $queue = app(QueueFactory::class)->connection('database');
    $handoff = app(QueueHandoff::class);

    $lock = Cache::lock(queueHandoffKey($message, $subscription->name()).':completed', 60);
    $lock->get();

    // --- Act ---
    $failure = null;

    try {
        $handoff->push($subscription, $message, $queue);
    } catch (Throwable $exception) {
        $failure = $exception;
    }

    $queuedWhileUncertain = DB::connection('testing')->table('jobs')->count();

    $lock->release();
    $handoff->push($subscription, $message, $queue);

    // --- Assert ---
    expect($failure)->toBeInstanceOf(ConsumerException::class);
    expect($failure?->getMessage())->toContain('unexpected owner');
    expect($queuedWhileUncertain)->toBe(0);
    expect(DB::connection('testing')->table('jobs')->count())->toBe(1);
});

test('caps the attempt lock lifetime at 60 seconds while keeping completion for the configured expiry', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.handoff_idempotency.expiry', 600);

    $store = Mockery::mock(ArrayStore::class)->makePartial();
    $store->shouldReceive('lock')->andReturnUsing(
        static function (string $name, int $seconds = 0, ?string $owner = null) use ($store): ArrayLock {
            if (! str_ends_with($name, ':attempt')) {
                return new ArrayLock($store, $name, $seconds, $owner);
            }

            return new class($store, $name, $seconds, $owner) extends ArrayLock
            {
                public function release(): bool
                {
                    return false;
                }
            };
        },
    );

    Cache::extend('capped_attempt_expiry', fn (): Repository => Cache::repository($store));
    config()->set('cache.stores.capped_attempt_expiry', ['driver' => 'capped_attempt_expiry']);
    config()->set('spoolrail.handoff_idempotency.cache_store', 'capped_attempt_expiry');

    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $queue = Mockery::mock(Queue::class);
    $queue->expects('push')->once()->ordered()->andThrow(new RuntimeException('Queue temporarily unavailable.'));
    $queue->expects('push')->once()->ordered()->andReturn('queued');
    $handoff = app(QueueHandoff::class);

    // --- Act ---
    try {
        $handoff->push($subscription, $message, $queue);
    } catch (RuntimeException) {
        // Expected initial push failure while attempt lock leaks.
    }

    $this->travel(59)->seconds();
    $outcomeAtFiftyNineSeconds = $handoff->push($subscription, $message, $queue);

    $this->travel(2)->seconds();
    $outcomeAtSixtyOneSeconds = $handoff->push($subscription, $message, $queue);

    $this->travel(599)->seconds();
    $outcomeAtSixSixtySeconds = $handoff->push($subscription, $message, $queue);

    // --- Assert ---
    expect($outcomeAtFiftyNineSeconds)->toBe(HandoffOutcome::InProgress);
    expect($outcomeAtSixtyOneSeconds)->toBe(HandoffOutcome::Queued);
    expect($outcomeAtSixSixtySeconds)->toBe(HandoffOutcome::AlreadyCompleted);
});

test('allows another handoff after a failed completion lock expires', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.handoff_idempotency.expiry', 60);

    $completionFailuresRemaining = 1;
    $store = Mockery::mock(ArrayStore::class)->makePartial();
    $store->shouldReceive('lock')->andReturnUsing(
        function (string $name, int $seconds, ?string $owner = null) use ($store, &$completionFailuresRemaining): ArrayLock {
            if (str_ends_with($name, ':completed') && $owner !== null && $completionFailuresRemaining > 0) {
                $completionFailuresRemaining--;
                new ArrayLock($store, $name, $seconds, 'interrupted-handoff')->get();
            }

            return new ArrayLock($store, $name, $seconds, $owner);
        },
    );

    Cache::extend('failed_handoff_completion', fn (): Repository => Cache::repository($store));
    config()->set('cache.stores.failed_handoff_completion', ['driver' => 'failed_handoff_completion']);
    config()->set('spoolrail.handoff_idempotency.cache_store', 'failed_handoff_completion');

    $reported = [];
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldReceive('report')->once()->andReturnUsing(static function (Throwable $exception) use (&$reported): void {
        $reported[] = $exception;
    });
    app()->instance(ExceptionHandler::class, $exceptions);

    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $queue = app(QueueFactory::class)->connection('database');
    $handoff = app(QueueHandoff::class);

    // --- Act ---
    $handoff->push($subscription, $message, $queue);
    $queuedAfterFailedCompletion = DB::connection('testing')->table('jobs')->count();

    $this->travel(61)->seconds();
    $handoff->push($subscription, $message, $queue);

    // --- Assert ---
    expect($reported)->toHaveCount(1);
    expect($reported[0])->toBeInstanceOf(ConsumerException::class);
    expect($queuedAfterFailedCompletion)->toBe(1);
    expect(DB::connection('testing')->table('jobs')->count())->toBe(2);
});

test('suppresses a redelivery when a completed handoff leaves its attempt lock behind', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.handoff_idempotency.expiry', 60);

    $events = [];
    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $queue = app(QueueFactory::class)->connection('database');
    $handoff = app(QueueHandoff::class);

    $handoff->push($subscription, $message, $queue);
    Cache::lock(queueHandoffKey($message, $subscription->name()).':attempt', 60)->get();

    foreach ([MessageQueueing::class, MessageQueued::class, MessageQueueingFailed::class] as $eventClass) {
        Event::listen($eventClass, static function (object $event) use (&$events): void {
            $events[] = $event;
        });
    }

    // --- Act ---
    $handoff->push($subscription, $message, $queue);

    // --- Assert ---
    expect(DB::connection('testing')->table('jobs')->count())->toBe(1);
    expect($events)->toBe([]);
});

test('rejects a contended attempt lock after an earlier completion lock expires', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.handoff_idempotency.expiry', 60);

    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $queue = app(QueueFactory::class)->connection('database');
    $handoff = app(QueueHandoff::class);

    $handoff->push($subscription, $message, $queue);
    $this->travel(61)->seconds();
    Cache::lock(queueHandoffKey($message, $subscription->name()).':attempt', 60)->get();

    // --- Act ---
    $outcome = $handoff->push($subscription, $message, $queue);

    // --- Assert ---
    expect($outcome)->toBe(HandoffOutcome::InProgress);
    expect(DB::connection('testing')->table('jobs')->count())->toBe(1);
});

test('completes a handoff when releasing the attempt lock throws', function (): void {
    // --- Arrange ---
    $store = Mockery::mock(ArrayStore::class)->makePartial();
    $store->shouldReceive('lock')->andReturnUsing(
        static function (string $name, int $seconds = 0, ?string $owner = null) use ($store): ArrayLock {
            if (! str_ends_with($name, ':attempt')) {
                return new ArrayLock($store, $name, $seconds, $owner);
            }

            return new class($store, $name, $seconds, $owner) extends ArrayLock
            {
                public function release(): bool
                {
                    throw new RuntimeException('Cache store disconnected.');
                }
            };
        },
    );

    Cache::extend('failing_attempt_release', fn (): Repository => Cache::repository($store));
    config()->set('cache.stores.failing_attempt_release', ['driver' => 'failing_attempt_release']);
    config()->set('spoolrail.handoff_idempotency.cache_store', 'failing_attempt_release');

    $events = [];
    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $queue = app(QueueFactory::class)->connection('database');
    $handoff = app(QueueHandoff::class);

    foreach ([MessageQueueing::class, MessageQueued::class, MessageQueueingFailed::class] as $eventClass) {
        Event::listen($eventClass, static function (object $event) use (&$events): void {
            $events[] = $event;
        });
    }

    // --- Act ---
    $handoff->push($subscription, $message, $queue);
    $handoff->push($subscription, $message, $queue);

    // --- Assert ---
    expect(DB::connection('testing')->table('jobs')->count())->toBe(1);
    expect(array_map(static fn (object $event): string => $event::class, $events))->toBe([
        MessageQueueing::class,
        MessageQueued::class,
    ]);
});

test('preserves the original queue failure when releasing the attempt lock throws', function (): void {
    // --- Arrange ---
    $store = Mockery::mock(ArrayStore::class)->makePartial();
    $store->shouldReceive('lock')->andReturnUsing(
        static function (string $name, int $seconds = 0, ?string $owner = null) use ($store): ArrayLock {
            if (! str_ends_with($name, ':attempt')) {
                return new ArrayLock($store, $name, $seconds, $owner);
            }

            return new class($store, $name, $seconds, $owner) extends ArrayLock
            {
                public function release(): bool
                {
                    throw new RuntimeException('Cache store disconnected.');
                }
            };
        },
    );

    Cache::extend('failing_attempt_release_on_error', fn (): Repository => Cache::repository($store));
    config()->set('cache.stores.failing_attempt_release_on_error', ['driver' => 'failing_attempt_release_on_error']);
    config()->set('spoolrail.handoff_idempotency.cache_store', 'failing_attempt_release_on_error');

    $queueFailure = new RuntimeException('Laravel Queue is unavailable.');
    $queue = Mockery::mock(Queue::class);
    $queue->expects('push')->once()->andThrow($queueFailure);
    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());

    // --- Act ---
    $caught = null;

    try {
        app(QueueHandoff::class)->push($subscription, $message, $queue);
    } catch (Throwable $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught)->toBe($queueFailure);
});

test('inspects completion state read-only without probing on fresh messages', function (): void {
    // --- Arrange ---
    $backingStore = new ArrayStore;
    $completionAcquires = [];
    $store = new class($backingStore, $completionAcquires) extends ArrayStore implements LockProvider
    {
        /** @var array<int, ?string> */
        public array $acquires;

        /**
         * @param  array<int, ?string>  $acquires
         */
        public function __construct(
            private ArrayStore $backing,
            array &$acquires,
        ) {
            parent::__construct();
            $this->acquires = &$acquires;
        }

        public function lock($name, $seconds = 0, $owner = null): CacheLock
        {
            $acquires = &$this->acquires;

            return new class($this->backing, $name, $seconds, $owner, $acquires) extends CacheLock
            {
                /** @var array<int, ?string> */
                private array $acquires;

                /**
                 * @param  array<int, ?string>  $acquires
                 */
                public function __construct(
                    ArrayStore $store,
                    string $name,
                    int $seconds,
                    ?string $owner,
                    array &$acquires,
                ) {
                    parent::__construct($store, $name, $seconds, $owner);
                    $this->acquires = &$acquires;
                }

                public function acquire(): bool
                {
                    if (str_ends_with($this->name, ':completed')) {
                        $this->acquires[] = $this->owner;
                    }

                    return parent::acquire();
                }

                public function release(): bool
                {
                    if (str_ends_with($this->name, ':completed')) {
                        return true;
                    }

                    return parent::release();
                }
            };
        }
    };

    Cache::extend('cache_lock_store', fn (): Repository => Cache::repository($store));
    config()->set('cache.stores.cache_lock_store', ['driver' => 'cache_lock_store']);
    config()->set('spoolrail.handoff_idempotency.cache_store', 'cache_lock_store');

    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $queue = app(QueueFactory::class)->connection('database');
    $handoff = app(QueueHandoff::class);

    // --- Act ---
    $handoff->push($subscription, $message, $queue);
    $handoff->push($subscription, $message, $queue);

    // --- Assert ---
    expect(DB::connection('testing')->table('jobs')->count())->toBe(1);
    expect($completionAcquires)->toBe(['spoolrail:completed']);
});

test('reads database completion locks from the write connection and honors expiration', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.handoff_idempotency.expiry', 60);

    $writePdo = new PDO('sqlite::memory:');
    $readPdo = new PDO('sqlite::memory:');
    $schema = 'create table cache_locks ("key" varchar not null primary key, "owner" varchar not null, "expiration" integer not null)';
    $writePdo->exec($schema);
    $readPdo->exec($schema);

    $connection = new SQLiteConnection($writePdo, ':memory:', '', ['sticky' => false]);
    $connection->setReadPdo($readPdo);
    $store = new DatabaseStore($connection, 'cache', 'test:', 'cache_locks', [0, 100]);

    Cache::extend('split_database_locks', fn (): Repository => Cache::repository($store));
    config()->set('cache.stores.split_database_locks', ['driver' => 'split_database_locks']);
    config()->set('spoolrail.handoff_idempotency.cache_store', 'split_database_locks');

    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $queue = app(QueueFactory::class)->connection('database');
    $handoff = app(QueueHandoff::class);

    // --- Act ---
    $handoff->push($subscription, $message, $queue);
    $duplicateOutcome = $handoff->push($subscription, $message, $queue);
    $queuedBeforeExpiry = DB::connection('testing')->table('jobs')->count();

    $this->travel(61)->seconds();
    $afterExpiryOutcome = $handoff->push($subscription, $message, $queue);

    // --- Assert ---
    expect($duplicateOutcome)->toBe(HandoffOutcome::AlreadyCompleted);
    expect($afterExpiryOutcome)->toBe(HandoffOutcome::Queued);
    expect($queuedBeforeExpiry)->toBe(1);
    expect(DB::connection('testing')->table('jobs')->count())->toBe(2);
});

test('accepts an already active completion lock owned by spoolrail when retaining completion', function (): void {
    // --- Arrange ---
    $store = Mockery::mock(ArrayStore::class)->makePartial();
    $store->shouldReceive('lock')->andReturnUsing(
        static function (string $name, int $seconds, ?string $owner = null) use ($store): ArrayLock {
            if (str_ends_with($name, ':completed') && $owner !== null) {
                new ArrayLock($store, $name, $seconds, 'spoolrail:completed')->get();
            }

            return new ArrayLock($store, $name, $seconds, $owner);
        },
    );

    Cache::extend('preexisting_completion_lock', fn (): Repository => Cache::repository($store));
    config()->set('cache.stores.preexisting_completion_lock', ['driver' => 'preexisting_completion_lock']);
    config()->set('spoolrail.handoff_idempotency.cache_store', 'preexisting_completion_lock');

    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $queue = app(QueueFactory::class)->connection('database');

    // --- Act ---
    app(QueueHandoff::class)->push($subscription, $message, $queue);

    // --- Assert ---
    expect(DB::connection('testing')->table('jobs')->count())->toBe(1);
});

test('retains the completion lock before dispatching MessageQueued', function (): void {
    // --- Arrange ---
    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $queue = app(QueueFactory::class)->connection('database');
    $completionKey = queueHandoffKey($message, $subscription->name()).':completed';
    $completionOwnedDuringEvent = null;

    Event::listen(MessageQueued::class, static function () use ($completionKey, &$completionOwnedDuringEvent): void {
        $completionOwnedDuringEvent = Cache::lock($completionKey, 60, 'spoolrail:completed')->isOwnedByCurrentProcess();
    });

    // --- Act ---
    app(QueueHandoff::class)->push($subscription, $message, $queue);

    // --- Assert ---
    expect($completionOwnedDuringEvent)->toBeTrue();
});

test('hands off a fresh message when a Memcached completion lock is not found', function (): void {
    // --- Arrange ---
    $store = memcachedStore();

    Cache::extend('memcached_missing', fn (): Repository => Cache::repository($store));
    config()->set('cache.stores.memcached_missing', ['driver' => 'memcached_missing']);
    config()->set('spoolrail.handoff_idempotency.cache_store', 'memcached_missing');

    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $completionKey = queueHandoffKey($message, $subscription->name()).':completed';
    $queue = Mockery::mock(Queue::class);
    $queue->expects('push')->once()->andReturn('queued');

    // --- Act ---
    app(QueueHandoff::class)->push($subscription, $message, $queue);

    // --- Assert ---
    expect($store->get($completionKey))->toBe('spoolrail:completed');
});

test('suppresses a duplicate handoff when a Memcached completion lock is active', function (): void {
    // --- Arrange ---
    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $completionKey = queueHandoffKey($message, $subscription->name()).':completed';
    $store = memcachedStore([
        "test:$completionKey" => 'spoolrail:completed',
    ]);

    Cache::extend('memcached_completed', fn (): Repository => Cache::repository($store));
    config()->set('cache.stores.memcached_completed', ['driver' => 'memcached_completed']);
    config()->set('spoolrail.handoff_idempotency.cache_store', 'memcached_completed');

    $queue = Mockery::mock(Queue::class);
    $queue->shouldNotReceive('push');

    // --- Act ---
    app(QueueHandoff::class)->push($subscription, $message, $queue);

    // --- Assert ---
    expect($store->get($completionKey))->toBe('spoolrail:completed');
});

test('fails closed before queuing when reading a Memcached completion lock errors', function (): void {
    // --- Arrange ---
    $store = memcachedStore(readErrorCode: 31);

    Cache::extend('memcached_error', fn (): Repository => Cache::repository($store));
    config()->set('cache.stores.memcached_error', ['driver' => 'memcached_error']);
    config()->set('spoolrail.handoff_idempotency.cache_store', 'memcached_error');

    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $queue = Mockery::mock(Queue::class);
    $queue->shouldNotReceive('push');

    // --- Act ---
    $caught = null;

    try {
        app(QueueHandoff::class)->push($subscription, $message, $queue);
    } catch (Throwable $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught)->toBeInstanceOf(RuntimeException::class);
    expect($caught)->not->toBeInstanceOf(ConsumerException::class);
});

test('reads a generic completion lock owner once during handoff inspection', function (): void {
    // --- Arrange ---
    $backingStore = new ArrayStore;
    $completionOwnerReads = 0;
    $store = new class($backingStore, $completionOwnerReads) extends ArrayStore implements LockProvider
    {
        public int $ownerReads;

        public function __construct(
            private ArrayStore $backing,
            int &$ownerReads,
        ) {
            parent::__construct();
            $this->ownerReads = &$ownerReads;
        }

        public function lock($name, $seconds = 0, $owner = null): CacheLock
        {
            $ownerReads = &$this->ownerReads;

            return new class($this->backing, $name, $seconds, $owner, $ownerReads) extends CacheLock
            {
                private int $ownerReads;

                public function __construct(
                    ArrayStore $store,
                    string $name,
                    int $seconds,
                    ?string $owner,
                    int &$ownerReads,
                ) {
                    parent::__construct($store, $name, $seconds, $owner);
                    $this->ownerReads = &$ownerReads;
                }

                protected function getCurrentOwner(): mixed
                {
                    if (str_ends_with($this->name, ':completed')) {
                        $this->ownerReads++;
                    }

                    return parent::getCurrentOwner();
                }
            };
        }
    };

    Cache::extend('counting_generic_locks', fn (): Repository => Cache::repository($store));
    config()->set('cache.stores.counting_generic_locks', ['driver' => 'counting_generic_locks']);
    config()->set('spoolrail.handoff_idempotency.cache_store', 'counting_generic_locks');

    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $freshMessage = receivedOrderMessage($subscription->name());
    $unknownOwnerMessage = receivedOrderMessage($subscription->name());
    $backingStore->put(
        queueHandoffKey($unknownOwnerMessage, $subscription->name()).':completed',
        'other-worker',
        60,
    );

    $queue = app(QueueFactory::class)->connection('database');
    $handoff = app(QueueHandoff::class);

    // --- Act ---
    $handoff->push($subscription, $freshMessage, $queue);
    $readsWhenAbsent = $completionOwnerReads;

    $completionOwnerReads = 0;
    $handoff->push($subscription, $freshMessage, $queue);
    $readsWhenCompleted = $completionOwnerReads;

    $completionOwnerReads = 0;
    $caught = null;

    try {
        $handoff->push($subscription, $unknownOwnerMessage, $queue);
    } catch (Throwable $exception) {
        $caught = $exception;
    }

    $readsWhenUnknownOwner = $completionOwnerReads;

    // --- Assert ---
    expect($readsWhenAbsent)->toBe(1);
    expect($readsWhenCompleted)->toBe(1);
    expect($readsWhenUnknownOwner)->toBe(1);
    expect($caught)->toBeInstanceOf(ConsumerException::class);
    expect(DB::connection('testing')->table('jobs')->count())->toBe(1);
});

test('promotes database handoff locks in place with two SQL round trips', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.handoff_idempotency.expiry', 600);

    $connection = configureSqliteLockStore('single_key_database_locks');
    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $queue = Mockery::mock(Queue::class);
    $queue->expects('push')->once()->andReturn('queued');
    $handoff = app(QueueHandoff::class);

    // --- Act ---
    $connection->enableQueryLog();
    $handoff->push($subscription, $message, $queue);
    $happyPathQueries = $connection->getQueryLog();
    $connection->disableQueryLog();

    $duplicateOutcome = $handoff->push($subscription, $message, $queue);

    // --- Assert ---
    expect($duplicateOutcome)->toBe(HandoffOutcome::AlreadyCompleted);
    expect($happyPathQueries)->toHaveCount(2);
    expect(strtolower($happyPathQueries[0]['query']))->toStartWith('insert');
    expect(strtolower($happyPathQueries[1]['query']))->toStartWith('update');
    expect($connection->table('cache_locks')->where('key', 'test:'.queueHandoffKey($message, $subscription->name()))->value('owner'))
        ->toBe('spoolrail:completed');
});

test('recovers a pruned database handoff lock row during completion', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.handoff_idempotency.expiry', 600);

    $connection = configureSqliteLockStore('pruned_database_locks');
    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $queue = Mockery::mock(Queue::class);
    $queue->expects('push')
        ->once()
        ->andReturnUsing(static function () use ($connection): string {
            $connection->table('cache_locks')->delete();

            return 'queued';
        });
    $handoff = app(QueueHandoff::class);

    // --- Act ---
    $handoff->push($subscription, $message, $queue);
    $handoff->push($subscription, $message, $queue);

    // --- Assert ---
    expect($connection->table('cache_locks')->where('key', 'test:'.queueHandoffKey($message, $subscription->name()))->value('owner'))
        ->toBe('spoolrail:completed');
});

test('defers a database handoff as in progress while another worker holds the attempt lock', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.handoff_idempotency.expiry', 600);

    configureSqliteLockStore('contended_database_locks');
    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $handoff = app(QueueHandoff::class);
    $contendedQueue = Mockery::mock(Queue::class);
    $contendedQueue->shouldNotReceive('push');
    $contendedOutcome = null;
    $queue = Mockery::mock(Queue::class);
    $queue->expects('push')
        ->once()
        ->andReturnUsing(static function () use ($handoff, $subscription, $message, $contendedQueue, &$contendedOutcome): string {
            $contendedOutcome = $handoff->push($subscription, $message, $contendedQueue);

            return 'queued';
        });

    // --- Act ---
    $firstOutcome = $handoff->push($subscription, $message, $queue);

    // --- Assert ---
    expect($firstOutcome)->toBe(HandoffOutcome::Queued);
    expect($contendedOutcome)->toBe(HandoffOutcome::InProgress);
});

test('promotes RedisLock in place with two commands and suppresses duplicates', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.handoff_idempotency.expiry', 600);

    $stored = [];
    $commands = [];
    $redis = Mockery::mock(RedisConnection::class);
    $redis->shouldReceive('set')
        ->andReturnUsing(static function (string $key, string $owner, string $mode, int $seconds, string $condition) use (&$stored, &$commands): bool {
            $commands[] = ['set', $key, $seconds];

            if (isset($stored[$key])) {
                return false;
            }

            $stored[$key] = $owner;

            return true;
        });
    $redis->shouldReceive('command')
        ->andReturnUsing(static function (string $command, array $parameters) use (&$stored, &$commands): bool {
            if ($command !== 'setex') {
                throw new RuntimeException("Unexpected Redis command [$command].");
            }

            [$key, $expiry, $completionOwner] = $parameters;
            $commands[] = ['setex', $key, $expiry, $completionOwner];
            $stored[$key] = $completionOwner;

            return true;
        });
    $redis->shouldReceive('get')
        ->andReturnUsing(static function (string $key) use (&$stored, &$commands): ?string {
            $commands[] = ['get', $key];

            return $stored[$key] ?? null;
        });

    $store = redisStore($redis, 'prefix:');

    Cache::extend('fake_redis_locks', fn (): Repository => Cache::repository($store));
    config()->set('cache.stores.fake_redis_locks', ['driver' => 'fake_redis_locks']);
    config()->set('spoolrail.handoff_idempotency.cache_store', 'fake_redis_locks');

    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $expectedKey = 'prefix:'.queueHandoffKey($message, $subscription->name());
    $queue = Mockery::mock(Queue::class);
    $queue->expects('push')->once()->andReturn('queued');
    $handoff = app(QueueHandoff::class);

    // --- Act ---
    $handoff->push($subscription, $message, $queue);
    $happyPathCommands = $commands;
    $duplicateOutcome = $handoff->push($subscription, $message, $queue);

    // --- Assert ---
    expect($duplicateOutcome)->toBe(HandoffOutcome::AlreadyCompleted);
    expect($happyPathCommands)->toHaveCount(2);
    expect($happyPathCommands[0])->toBe(['set', $expectedKey, 60]);
    expect($happyPathCommands[1])->toBe(['setex', $expectedKey, 600, 'spoolrail:completed']);
    expect($stored[$expectedKey])->toBe('spoolrail:completed');
});

test('promotes PhpRedisLock via setex and preserves completion after takeover release', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.handoff_idempotency.expiry', 600);

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldNotReceive('report');
    app()->instance(ExceptionHandler::class, $exceptions);

    $stored = [];
    $redis = Mockery::mock(PhpRedisConnection::class);
    $redis->shouldReceive('set')
        ->andReturnUsing(static function (string $key, string $owner) use (&$stored): bool {
            if (isset($stored[$key])) {
                return false;
            }

            $stored[$key] = $owner;

            return true;
        });
    $redis->shouldReceive('command')
        ->andReturnUsing(static function (string $command, array $parameters) use (&$stored): bool|int {
            if ($command === 'setex') {
                [$key, , $completionOwner] = $parameters;
                $stored[$key] = $completionOwner;

                return true;
            }

            if ($command === 'eval') {
                [$key, $owner] = $parameters[1];

                if (($stored[$key] ?? null) === $owner) {
                    unset($stored[$key]);

                    return 1;
                }

                return 0;
            }

            throw new RuntimeException("Unexpected PhpRedis command [$command].");
        });
    $redis->shouldReceive('pack')
        ->andReturnUsing(static fn (array $values): array => $values);
    $redis->shouldReceive('get')
        ->andReturnUsing(static function (string $key) use (&$stored): ?string {
            return $stored[$key] ?? null;
        });

    $store = redisStore($redis, 'prefix:');

    Cache::extend('fake_phpredis_locks', fn (): Repository => Cache::repository($store));
    config()->set('cache.stores.fake_phpredis_locks', ['driver' => 'fake_phpredis_locks']);
    config()->set('spoolrail.handoff_idempotency.cache_store', 'fake_phpredis_locks');

    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $handoffKey = queueHandoffKey($message, $subscription->name());
    $prefixedKey = "prefix:$handoffKey";
    $takeoverLock = null;
    $queue = Mockery::mock(Queue::class);
    $queue->expects('push')->once()->andReturnUsing(static function () use ($store, $handoffKey, $prefixedKey, &$stored, &$takeoverLock): string {
        unset($stored[$prefixedKey]);
        $takeoverLock = $store->lock($handoffKey, 60, 'other-worker');
        $takeoverLock->get();

        return 'queued';
    });
    $handoff = app(QueueHandoff::class);

    // --- Act ---
    $handoff->push($subscription, $message, $queue);
    $takeoverReleased = $takeoverLock?->release();
    $handoff->push($subscription, $message, $queue);

    // --- Assert ---
    expect($takeoverReleased)->toBeFalse();
    expect($stored[$prefixedKey])->toBe('spoolrail:completed');
});

test('overwrites a takeover database lock on completion and survives takeover release', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.handoff_idempotency.expiry', 600);

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldNotReceive('report');
    app()->instance(ExceptionHandler::class, $exceptions);

    $connection = configureSqliteLockStore('stolen_database_locks');
    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $handoffKey = queueHandoffKey($message, $subscription->name());
    $prefixedKey = "test:$handoffKey";
    $takeoverLock = null;
    $queue = Mockery::mock(Queue::class);
    $queue->expects('push')->once()->andReturnUsing(static function () use ($connection, $handoffKey, $prefixedKey, &$takeoverLock): string {
        $connection->table('cache_locks')->where('key', $prefixedKey)->delete();
        $takeoverLock = Cache::store('stolen_database_locks')->lock($handoffKey, 60, 'other-worker');
        $takeoverLock->get();

        return 'queued';
    });
    $handoff = app(QueueHandoff::class);

    // --- Act ---
    $handoff->push($subscription, $message, $queue);
    $takeoverReleased = $takeoverLock?->release();
    $handoff->push($subscription, $message, $queue);

    // --- Assert ---
    expect($takeoverReleased)->toBeFalse();
    expect($connection->table('cache_locks')->where('key', $prefixedKey)->value('owner'))->toBe('spoolrail:completed');
});

test('accepts an already completed database row during promotion without reporting', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.handoff_idempotency.expiry', 600);

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldNotReceive('report');
    app()->instance(ExceptionHandler::class, $exceptions);

    $connection = configureSqliteLockStore('completed_database_locks');
    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $key = 'test:'.queueHandoffKey($message, $subscription->name());
    $queue = Mockery::mock(Queue::class);
    $queue->expects('push')->once()->andReturnUsing(static function () use ($connection, $key): string {
        $connection->table('cache_locks')
            ->where('key', $key)
            ->update(['owner' => 'spoolrail:completed']);

        return 'queued';
    });

    // --- Act ---
    app(QueueHandoff::class)->push($subscription, $message, $queue);

    // --- Assert ---
    expect($connection->table('cache_locks')->where('key', $key)->value('owner'))->toBe('spoolrail:completed');
});

test('preserves a committed database promotion when the update response fails', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.handoff_idempotency.expiry', 600);

    $reported = [];
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldReceive('report')->once()->andReturnUsing(static function (Throwable $exception) use (&$reported): void {
        $reported[] = $exception;
    });
    app()->instance(ExceptionHandler::class, $exceptions);

    $pdo = sqliteLockPdo();
    $failNextUpdate = false;
    $connection = new class($pdo, $failNextUpdate) extends SQLiteConnection
    {
        public bool $failNextUpdate;

        public function __construct(PDO $pdo, bool &$failNextUpdate)
        {
            parent::__construct($pdo, ':memory:', '', ['sticky' => false]);
            $this->failNextUpdate = &$failNextUpdate;
        }

        public function update($query, $bindings = []): int
        {
            $affected = parent::update($query, $bindings);

            if ($this->failNextUpdate) {
                $this->failNextUpdate = false;

                throw new RuntimeException('Database connection lost after commit.');
            }

            return $affected;
        }
    };
    configureSqliteLockStore('throwing_database_locks', $connection);

    $subscription = (new SubscriptionRegistry)
        ->subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class);
    $message = receivedOrderMessage($subscription->name());
    $key = 'test:'.queueHandoffKey($message, $subscription->name());
    $queue = Mockery::mock(Queue::class);
    $queue->expects('push')->once()->andReturnUsing(static function () use (&$failNextUpdate): string {
        $failNextUpdate = true;

        return 'queued';
    });
    $handoff = app(QueueHandoff::class);

    // --- Act ---
    $handoff->push($subscription, $message, $queue);
    $handoff->push($subscription, $message, $queue);

    // --- Assert ---
    expect($reported)->toHaveCount(1);
    expect($reported[0])->toBeInstanceOf(ConsumerException::class);
    expect($reported[0]->getPrevious()?->getMessage())->toBe('Database connection lost after commit.');
    expect($connection->table('cache_locks')->where('key', $key)->value('owner'))->toBe('spoolrail:completed');
});

function sqliteLockPdo(): PDO
{
    $pdo = new PDO('sqlite::memory:');
    $pdo->exec('create table cache_locks ("key" varchar not null primary key, "owner" varchar not null, "expiration" integer not null)');

    return $pdo;
}

function configureSqliteLockStore(string $storeName, ?SQLiteConnection $connection = null): SQLiteConnection
{
    $connection ??= new SQLiteConnection(sqliteLockPdo(), ':memory:', '', ['sticky' => false]);
    $store = new DatabaseStore($connection, 'cache', 'test:', 'cache_locks', [0, 100]);

    Cache::extend($storeName, fn (): Repository => Cache::repository($store));
    config()->set("cache.stores.$storeName", ['driver' => $storeName]);
    config()->set('spoolrail.handoff_idempotency.cache_store', $storeName);

    return $connection;
}

function redisStore(RedisConnection $connection, string $prefix = 'prefix:'): RedisStore
{
    $factory = Mockery::mock(RedisFactory::class);
    $factory->shouldReceive('connection')->andReturn($connection);

    return new RedisStore($factory, $prefix);
}

/**
 * @param  array<string, mixed>  $values
 */
function memcachedStore(array $values = [], ?int $readErrorCode = null): MemcachedStore
{
    $client = new class($values, $readErrorCode)
    {
        private int $resultCode = 0;

        /**
         * @param  array<string, mixed>  $values
         */
        public function __construct(
            private array $values,
            private ?int $readErrorCode,
        ) {}

        public function add(string $key, mixed $value, int $expiration = 0): bool
        {
            if (array_key_exists($key, $this->values)) {
                $this->resultCode = 14;

                return false;
            }

            $this->values[$key] = $value;
            $this->resultCode = 0;

            return true;
        }

        public function get(string $key): mixed
        {
            if ($this->readErrorCode !== null) {
                $this->resultCode = $this->readErrorCode;

                return false;
            }

            if (! array_key_exists($key, $this->values)) {
                $this->resultCode = 16;

                return false;
            }

            $this->resultCode = 0;

            return $this->values[$key];
        }

        public function delete(string $key): bool
        {
            unset($this->values[$key]);
            $this->resultCode = 0;

            return true;
        }

        public function getResultCode(): int
        {
            return $this->resultCode;
        }
    };

    $store = new ReflectionClass(MemcachedStore::class)->newInstanceWithoutConstructor();
    new ReflectionProperty(MemcachedStore::class, 'memcached')->setValue($store, $client);
    new ReflectionProperty(MemcachedStore::class, 'prefix')->setValue($store, 'test:');

    return $store;
}

function queueHandoffKey(Message $message, string $subscription): string
{
    return 'spoolrail:handoff:'.hash('xxh128', "$subscription:$message->id");
}

function receivedOrderMessage(string $subscription): Message
{
    return Message::make('order.created', [])->withTransport(new TransportContext(
        driver: 'array',
        connectionName: 'array',
        topic: 'orders',
        subscription: $subscription,
        headers: [],
    ));
}
