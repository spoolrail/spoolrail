<?php

declare(strict_types=1);

use Carbon\CarbonImmutable;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Event;
use Illuminate\Support\Facades\Exceptions;
use Illuminate\Support\Facades\Schema;
use Spoolrail\Spoolrail\Connection;
use Spoolrail\Spoolrail\Contracts\Driver;
use Spoolrail\Spoolrail\Events\MessagePublicationFailed;
use Spoolrail\Spoolrail\Events\MessagePublished;
use Spoolrail\Spoolrail\Events\MessagePublishing;
use Spoolrail\Spoolrail\Events\MessageStaged;
use Spoolrail\Spoolrail\Events\MessageStaging;
use Spoolrail\Spoolrail\Events\MessageStagingFailed;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\InvalidMessageException;
use Spoolrail\Spoolrail\Exceptions\PublicationException;
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\Message;
use Spoolrail\Spoolrail\MessageEnvelope;
use Spoolrail\Spoolrail\Tests\Concerns\InteractsWithOutbox;

uses(InteractsWithOutbox::class);

afterEach(function (): void {
    CarbonImmutable::setTestNow();
});

test('observes one publication lifecycle around retries and header transformation', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.enabled', false);
    config()->set('spoolrail.publisher_retries', [
        'times' => 1,
        'delay_milliseconds' => 0,
    ]);
    config()->set('spoolrail.connections.events', ['driver' => 'observed']);

    $timeline = [];
    $observed = [];
    $attempts = 0;
    $driver = Mockery::mock(Driver::class);
    $driver->expects('publish')
        ->twice()
        ->andReturnUsing(function (string $topic, string $body, array $headers, ?string $orderingKey) use (&$attempts, &$timeline): void {
            $timeline[] = 'attempt';
            $attempts++;

            expect($headers)->toBe([
                'correlation-id' => 'order-42',
                'traceparent' => '00-trace-span-01',
            ]);

            if ($attempts === 1) {
                throw PublicationException::notSent(new RuntimeException('Broker unavailable.'));
            }
        });

    Spoolrail::extend('observed', static fn (): Driver => $driver);
    Spoolrail::transformHeadersUsing(
        static function (array $headers) use (&$timeline): array {
            $timeline[] = 'transform';
            $headers['traceparent'] = '00-trace-span-01';

            return $headers;
        },
    );

    Event::listen(MessagePublishing::class, static function (MessagePublishing $event) use (&$timeline, &$observed): void {
        $timeline[] = MessagePublishing::class;
        $observed[] = $event;
    });
    Event::listen(MessagePublished::class, static function (MessagePublished $event) use (&$timeline, &$observed): void {
        $timeline[] = MessagePublished::class;
        $observed[] = $event;
    });

    $message = Message::make('order.created', ['order_id' => 42]);

    // --- Act ---
    $published = Spoolrail::connection('events')->publish(
        'orders',
        $message,
        ['correlation-id' => 'order-42'],
        'order:42',
    );

    // --- Assert ---
    expect($timeline)->toBe([
        MessagePublishing::class,
        'transform',
        'attempt',
        'attempt',
        MessagePublished::class,
    ]);
    expect($observed[0]->connectionName)->toBe('events');
    expect($observed[0]->topic)->toBe('orders');
    expect($observed[0]->message)->toBe($published);
    expect($observed[0]->headers)->toBe(['correlation-id' => 'order-42']);
    expect($observed[0]->orderingKey)->toBe('order:42');
    expect($observed[1]->message)->toBe($published);
    expect($observed[1]->headers)->toBe([
        'correlation-id' => 'order-42',
        'traceparent' => '00-trace-span-01',
    ]);
});

test('reports one publication failure without allowing its observer to replace it', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.enabled', false);
    config()->set('spoolrail.publisher_retries.times', 0);
    config()->set('spoolrail.connections.events', ['driver' => 'failing']);

    $failure = PublicationException::notSent(new RuntimeException('Broker unavailable.'));
    $events = [];
    $driver = Mockery::mock(Driver::class);
    $driver->expects('publish')->once()->andThrow($failure);

    Spoolrail::extend('failing', static fn (): Driver => $driver);

    Event::listen(MessagePublishing::class, static function (MessagePublishing $event) use (&$events): void {
        $events[] = $event;
    });
    Event::listen(MessagePublished::class, static function (MessagePublished $event) use (&$events): void {
        $events[] = $event;
    });
    Event::listen(MessagePublicationFailed::class, static function (MessagePublicationFailed $event) use (&$events): never {
        $events[] = $event;

        throw new RuntimeException('Observer failed.');
    });

    // --- Act ---
    $caught = null;

    try {
        Spoolrail::connection('events')->publish(
            'orders',
            Message::make('order.created', ['order_id' => 42]),
        );
    } catch (Throwable $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught)->toBe($failure);
    expect(array_map(static fn (object $event): string => $event::class, $events))->toBe([
        MessagePublishing::class,
        MessagePublicationFailed::class,
    ]);
    expect($events[1]->exception)->toBe($failure);
});

test('reports failing before and terminal observers without changing a successful publication', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.enabled', false);
    config()->set('spoolrail.connections.events', ['driver' => 'successful']);

    $exceptions = Exceptions::fake();
    $driver = Mockery::mock(Driver::class);
    $driver->expects('publish')
        ->once()
        ->with('orders', Mockery::type('string'), ['correlation-id' => 'order-42'], null);

    Spoolrail::extend('successful', static fn (): Driver => $driver);

    Event::listen(MessagePublishing::class, static function (): never {
        throw new RuntimeException('Before observer failed.');
    });
    Event::listen(MessagePublished::class, static function (): never {
        throw new RuntimeException('Terminal observer failed.');
    });

    // --- Act ---
    $published = Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['order_id' => 42]),
        ['correlation-id' => 'order-42'],
    );

    // --- Assert ---
    expect($published->publishedAt)->not->toBeNull();
    expect(array_map(static fn (Throwable $exception): string => $exception->getMessage(), $exceptions->reported()))->toBe([
        'Before observer failed.',
        'Terminal observer failed.',
    ]);
});

test('reports a repeatedly failing observer again only after the exception cooldown', function (): void {
    config()->set('spoolrail.exception_cooldown', 60);
    $exceptions = Exceptions::fake();
    Event::listen(MessageStaging::class, static fn (): never => throw new RuntimeException('Observer failed.'));

    Spoolrail::publish('orders', Message::make('order.created', ['order_id' => 1]));
    Spoolrail::publish('orders', Message::make('order.created', ['order_id' => 2]));
    $exceptions->assertReportedCount(1);

    $this->travel(61)->seconds();
    Spoolrail::publish('orders', Message::make('order.created', ['order_id' => 3]));
    $exceptions->assertReportedCount(2);
});

test('throttles observer failures by where their exceptions are created rather than by message', function (): void {
    $exceptions = Exceptions::fake();
    $failures = [
        InvalidMessageException::headerValueMustBeString('tenant-id'),
        InvalidMessageException::headerValueMustBeString('region'),
        InvalidMessageException::invalidOrderingKey(),
    ];
    Event::listen(MessageStaging::class, static function () use (&$failures): never {
        throw array_shift($failures);
    });

    Spoolrail::publish('orders', Message::make('order.created', ['order_id' => 1]));
    Spoolrail::publish('orders', Message::make('order.created', ['order_id' => 2]));
    Spoolrail::publish('orders', Message::make('order.created', ['order_id' => 3]));

    expect(array_map(static fn (Throwable $exception): string => $exception->getMessage(), $exceptions->reported()))->toBe([
        'Message header [tenant-id] must have a string value.',
        'The ordering key must contain between 1 and 128 printable ASCII characters without spaces.',
    ]);
});

test('reports every observer failure when the exception cooldown is zero', function (): void {
    config()->set('spoolrail.exception_cooldown', 0);
    $exceptions = Exceptions::fake();
    Event::listen(MessageStaging::class, static fn (): never => throw new RuntimeException('Observer failed.'));

    Spoolrail::publish('orders', Message::make('order.created', ['order_id' => 1]));
    Spoolrail::publish('orders', Message::make('order.created', ['order_id' => 2]));

    $exceptions->assertReportedCount(2);
});

test('reports a failing observer only after the surrounding transaction commits', function (): void {
    $exceptions = Exceptions::fake();
    Event::listen(MessageStaging::class, static fn (): never => throw new RuntimeException('Observer failed.'));

    DB::transaction(static function () use ($exceptions): void {
        Spoolrail::publish('orders', Message::make('order.created', ['order_id' => 42]));
        $exceptions->assertNothingReported();
    });

    $exceptions->assertReportedCount(1);
});

test('reports a failing observer when the surrounding transaction rolls back', function (): void {
    $exceptions = Exceptions::fake();
    Event::listen(MessageStaging::class, static fn (): never => throw new RuntimeException('Observer failed.'));

    DB::beginTransaction();
    Spoolrail::publish('orders', Message::make('order.created', ['order_id' => 42]));
    $exceptions->assertNothingReported();
    DB::rollBack();

    $exceptions->assertReportedCount(1);
});

test('reports a failing observer only after the outermost transaction finishes when a nested one rolls back', function (): void {
    $exceptions = Exceptions::fake();
    Event::listen(MessageStaging::class, static fn (): never => throw new RuntimeException('Observer failed.'));

    DB::beginTransaction();
    DB::beginTransaction();
    Spoolrail::publish('orders', Message::make('order.created', ['order_id' => 42]));
    DB::rollBack();
    $exceptions->assertNothingReported();
    DB::commit();

    $exceptions->assertReportedCount(1);
});

test('reports a failing observer without interrupting publication when no default database connection is configured', function (): void {
    config()->set('spoolrail.outbox.enabled', false);
    config()->set('database.default');
    $exceptions = Exceptions::fake();
    $failure = new RuntimeException('Observer failed.');
    Event::listen(MessagePublished::class, static fn (): never => throw $failure);

    Spoolrail::publish('orders', Message::make('order.created', ['order_id' => 42]));

    expect($exceptions->reported())->toBe([$failure]);
});

test('reports a failing observer without interrupting publication when the database service provider is not registered', function (): void {
    config()->set('spoolrail.outbox.enabled', false);
    app()->offsetUnset('db.transactions');
    $exceptions = Exceptions::fake();
    $failure = new RuntimeException('Observer failed.');
    Event::listen(MessagePublished::class, static fn (): never => throw $failure);

    Spoolrail::publish('orders', Message::make('order.created', ['order_id' => 42]));

    expect($exceptions->reported())->toBe([$failure]);
});

test('publishes without reporting a failing observer when the cache is unavailable', function (): void {
    config()->set('cache.default', 'database');
    $exceptions = Exceptions::fake();
    Event::listen(MessageStaging::class, static fn (): never => throw new RuntimeException('Observer failed.'));

    Spoolrail::publish('orders', Message::make('order.created', ['order_id' => 42]));

    expect(DB::table('outbox_publications')->count())->toBe(1);
    $exceptions->assertNothingReported();
});

test('replaces the transformer for an already resolved connection', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.enabled', false);
    config()->set('spoolrail.connections.events', ['driver' => 'recording']);

    $publishedHeaders = null;
    $driver = Mockery::mock(Driver::class);
    $driver->expects('publish')
        ->once()
        ->andReturnUsing(static function (string $topic, string $body, array $headers) use (&$publishedHeaders): void {
            $publishedHeaders = $headers;
        });

    Spoolrail::extend('recording', static fn (): Driver => $driver);
    $connection = Spoolrail::connection('events');
    Spoolrail::transformHeadersUsing(
        static fn (array $headers): array => [...$headers, 'first-transformer' => 'used'],
    );
    Spoolrail::transformHeadersUsing(
        static fn (array $headers): array => [...$headers, 'second-transformer' => 'used'],
    );

    // --- Act ---
    $connection->publish(
        'orders',
        Message::make('order.created', ['order_id' => 42]),
        ['correlation-id' => 'order-42'],
    );

    // --- Assert ---
    expect($publishedHeaders)->toBe([
        'correlation-id' => 'order-42',
        'second-transformer' => 'used',
    ]);
});

test('reports a throwing transformer and publishes the original headers', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.enabled', false);
    config()->set('spoolrail.connections.events', ['driver' => 'recording']);

    $failure = new RuntimeException('Transformer failed.');
    $exceptions = Exceptions::fake();
    $driver = Mockery::mock(Driver::class);
    $driver->expects('publish')
        ->once()
        ->with('orders', Mockery::type('string'), ['correlation-id' => 'order-42'], null);

    Spoolrail::extend('recording', static fn (): Driver => $driver);
    Spoolrail::transformHeadersUsing(static fn (array $headers): never => throw $failure);

    // --- Act ---
    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['order_id' => 42]),
        ['correlation-id' => 'order-42'],
    );

    // --- Assert ---
    expect($exceptions->reported())->toBe([$failure]);
});

test('reports a repeatedly failing transformer once after the surrounding transaction commits', function (): void {
    $exceptions = Exceptions::fake();
    Spoolrail::transformHeadersUsing(static fn (array $headers): never => throw new RuntimeException('Transformer failed.'));

    DB::transaction(static function () use ($exceptions): void {
        Spoolrail::publish('orders', Message::make('order.created', ['order_id' => 1]));
        Spoolrail::publish('orders', Message::make('order.created', ['order_id' => 2]));
        $exceptions->assertNothingReported();
    });

    $exceptions->assertReportedCount(1);
    expect(DB::table('outbox_publications')->count())->toBe(2);
});

test('reports a non-array transformer result and publishes the original headers', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.enabled', false);
    config()->set('spoolrail.connections.events', ['driver' => 'recording']);

    $exceptions = Exceptions::fake();
    $driver = Mockery::mock(Driver::class);
    $driver->expects('publish')
        ->once()
        ->with('orders', Mockery::type('string'), ['correlation-id' => 'order-42'], null);

    Spoolrail::extend('recording', static fn (): Driver => $driver);
    Spoolrail::transformHeadersUsing(static fn (array $headers): string => 'secret-tenant');

    // --- Act ---
    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['order_id' => 42]),
        ['correlation-id' => 'order-42'],
    );

    // --- Assert ---
    expect($exceptions->reported())->toHaveCount(1);
    expect($exceptions->reported()[0])->toBeInstanceOf(InvalidMessageException::class);
    expect($exceptions->reported()[0]->getMessage())->toBe(
        'Headers from the transformHeadersUsing() callback were not applied. The callback must return an array, but returned string.',
    );
});

test('reports an invalid transformer header once across retries and publishes only the original headers', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.enabled', false);
    config()->set('spoolrail.publisher_retries', ['times' => 1, 'delay_milliseconds' => 0]);
    config()->set('spoolrail.connections.events', ['driver' => 'recording']);

    $exceptions = Exceptions::fake();
    $attemptedHeaders = [];
    $driver = Mockery::mock(Driver::class);
    $driver->expects('publish')
        ->twice()
        ->andReturnUsing(static function (string $topic, string $body, array $headers) use (&$attemptedHeaders): void {
            $attemptedHeaders[] = $headers;

            if (count($attemptedHeaders) === 1) {
                throw PublicationException::notSent(new RuntimeException('Broker unavailable.'));
            }
        });

    Spoolrail::extend('recording', static fn (): Driver => $driver);
    Spoolrail::transformHeadersUsing(
        static fn (array $headers): array => [...$headers, 'traceparent' => 'trace', 'tenant-id' => null],
    );

    // --- Act ---
    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['order_id' => 42]),
        ['correlation-id' => 'order-42'],
    );

    // --- Assert ---
    expect($attemptedHeaders)->toBe([
        ['correlation-id' => 'order-42'],
        ['correlation-id' => 'order-42'],
    ]);
    expect($exceptions->reported())->toHaveCount(1);
    expect($exceptions->reported()[0])->toBeInstanceOf(InvalidMessageException::class);
    expect($exceptions->reported()[0]->getMessage())->toBe(
        'Headers from the transformHeadersUsing() callback were not applied. Message header [tenant-id] must have a string value.',
    );
});

test('reports an invalid transformer header once when an outbox publication is staged and later published', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.events', ['driver' => 'recording']);

    $exceptions = Exceptions::fake();
    $driver = Mockery::mock(Driver::class);
    $driver->expects('publish')
        ->once()
        ->with('orders', Mockery::type('string'), ['correlation-id' => 'order-42'], null);

    Spoolrail::extend('recording', static fn (): Driver => $driver);
    Spoolrail::transformHeadersUsing(
        static fn (array $headers): array => [...$headers, 'tenant-id' => null],
    );

    // --- Act ---
    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['order_id' => 42]),
        ['correlation-id' => 'order-42'],
    );
    $exitCode = $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
    expect($exceptions->reported())->toHaveCount(1);
    expect($exceptions->reported()[0]->getMessage())->toContain('Message header [tenant-id]');
});

test('reports transformer headers that make the publication oversized and publishes the original headers', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.enabled', false);
    config()->set('spoolrail.connections.events', ['driver' => 'recording']);
    CarbonImmutable::setTestNow('2026-08-31 12:00:00.000000 UTC');

    $exceptions = Exceptions::fake();
    $envelope = new MessageEnvelope;
    $originalHeaders = ['traceparent' => 'trace'];
    $empty = Message::make('order.created', ['body' => '']);
    $stamped = $empty->withPublishedAt(CarbonImmutable::now('UTC'));
    $originalHeaderBytes = strlen('traceparent') + strlen('trace') + strlen('String');
    $message = Message::make('order.created', [
        'body' => str_repeat(
            'a',
            Connection::MAX_PUBLICATION_BYTES - strlen($envelope->encode($stamped)) - $originalHeaderBytes,
        ),
    ]);

    $driver = Mockery::mock(Driver::class);
    $driver->expects('publish')
        ->once()
        ->with('orders', Mockery::type('string'), $originalHeaders, null);

    Spoolrail::extend('recording', static fn (): Driver => $driver);
    Spoolrail::transformHeadersUsing(
        static fn (array $headers): array => [...$headers, 'tracestate' => 'vendor=state'],
    );

    // --- Act ---
    Spoolrail::connection('events')->publish('orders', $message, $originalHeaders);

    // --- Assert ---
    expect($exceptions->reported())->toHaveCount(1);
    expect($exceptions->reported()[0])->toBeInstanceOf(InvalidMessageException::class);
    expect($exceptions->reported()[0]->getMessage())->toBe(
        'Headers from the transformHeadersUsing() callback were not applied. Serialized message publication is 262172 bytes; Spoolrail accepts at most 262144 bytes.',
    );
});

test('dispatches MessagePublicationFailed with driver ConfigurationException or InvalidMessageException unchanged', function (Throwable $failure): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.enabled', false);
    config()->set('spoolrail.connections.events', ['driver' => 'failing']);

    $observed = [];
    $driver = Mockery::mock(Driver::class);
    $driver->expects('publish')->once()->andThrow($failure);

    Spoolrail::extend('failing', static fn (): Driver => $driver);
    Event::listen(MessagePublicationFailed::class, static function (MessagePublicationFailed $event) use (&$observed): void {
        $observed[] = $event;
    });

    // --- Act ---
    $caught = null;

    try {
        Spoolrail::connection('events')->publish('orders', Message::make('order.created', []));
    } catch (Throwable $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught)->toBe($failure);
    expect($observed)->toHaveCount(1);
    expect($observed[0]->exception)->toBe($failure);
})->with([
    'configuration' => [fn (): ConfigurationException => ConfigurationException::undefinedConnection('events')],
    'invalid message' => [fn (): InvalidMessageException => InvalidMessageException::invalidTopic('bad')],
]);

test('observes staging and later publication while transforming headers only before storage', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.events', ['driver' => 'recording']);

    $timeline = [];
    $observed = [];
    $transformations = 0;
    $publishedHeaders = null;
    $driver = Mockery::mock(Driver::class);
    $driver->expects('publish')
        ->once()
        ->andReturnUsing(static function (string $topic, string $body, array $headers) use (&$publishedHeaders): void {
            $publishedHeaders = $headers;
        });

    Spoolrail::extend('recording', static fn (): Driver => $driver);
    Spoolrail::transformHeadersUsing(
        static function (array $headers) use (&$transformations): array {
            $transformations++;
            $headers['traceparent'] = '00-trace-span-01';

            return $headers;
        },
    );

    foreach ([MessageStaging::class, MessageStaged::class, MessagePublishing::class, MessagePublished::class] as $eventClass) {
        Event::listen($eventClass, static function (object $event) use (&$timeline, &$observed): void {
            $timeline[] = $event::class;
            $observed[] = $event;
        });
    }

    // --- Act ---
    $staged = Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['order_id' => 42]),
        ['correlation-id' => 'order-42'],
        'order:42',
    );
    $exitCode = $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
    expect($timeline)->toBe([
        MessageStaging::class,
        MessageStaged::class,
        MessagePublishing::class,
        MessagePublished::class,
    ]);
    expect($transformations)->toBe(1);
    expect($observed[0]->message)->toBe($staged);
    expect($observed[0]->headers)->toBe(['correlation-id' => 'order-42']);
    expect($observed[1]->headers)->toBe([
        'correlation-id' => 'order-42',
        'traceparent' => '00-trace-span-01',
    ]);
    expect($observed[1]->outboxId)->toBeInt();
    expect($observed[2]->message)->toEqual($staged);
    expect($observed[2]->headers)->toBe($observed[1]->headers);
    expect($observed[3]->headers)->toBe($observed[1]->headers);
    expect($publishedHeaders)->toBe($observed[1]->headers);
    expect(DB::table('outbox_publications')->count())->toBe(0);
});

test('announces a staged message after its transaction commits', function (): void {
    $timeline = [];
    Event::listen(MessageStaged::class, static function () use (&$timeline): void {
        $timeline[] = 'staged';
    });

    DB::transaction(static function () use (&$timeline): void {
        Spoolrail::publish('orders', Message::make('order.created', ['order_id' => 42]));
        $timeline[] = 'transaction finished';
    });

    expect($timeline)->toBe(['transaction finished', 'staged']);
});

test('does not announce a staged message when its transaction rolls back', function (): void {
    // --- Arrange ---
    $announced = false;
    Event::listen(MessageStaged::class, static function () use (&$announced): void {
        $announced = true;
    });

    // --- Act ---
    $caught = null;

    try {
        DB::transaction(static function (): never {
            Spoolrail::publish('orders', Message::make('order.created', ['order_id' => 42]));

            throw new RuntimeException('Payment declined.');
        });
    } catch (RuntimeException $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught?->getMessage())->toBe('Payment declined.');
    expect(DB::table('outbox_publications')->count())->toBe(0);
    expect($announced)->toBeFalse();
});

test('keeps a failing staged observer out of the committed transaction', function (): void {
    $observed = false;
    Event::listen(MessageStaged::class, static function () use (&$observed): never {
        $observed = true;

        throw new RuntimeException('Observer failed.');
    });

    $result = DB::transaction(static function (): string {
        Spoolrail::publish('orders', Message::make('order.created', ['order_id' => 42]));

        return 'order saved';
    });

    expect($observed)->toBeTrue();
    expect($result)->toBe('order saved');
    expect(DB::table('outbox_publications')->count())->toBe(1);
});

test('reports one staging failure without allowing its observer to replace it', function (): void {
    // --- Arrange ---
    $events = [];
    Schema::drop('outbox_publications');

    Event::listen(MessageStaging::class, static function (MessageStaging $event) use (&$events): void {
        $events[] = $event;
    });
    Event::listen(MessageStaged::class, static function (MessageStaged $event) use (&$events): void {
        $events[] = $event;
    });
    Event::listen(MessageStagingFailed::class, static function (MessageStagingFailed $event) use (&$events): never {
        $events[] = $event;

        throw new RuntimeException('Observer failed.');
    });

    // --- Act ---
    $caught = null;

    try {
        Spoolrail::publish(
            'orders',
            Message::make('order.created', ['order_id' => 42]),
        );
    } catch (Throwable $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught)->not->toBeNull();
    expect(array_map(static fn (object $event): string => $event::class, $events))->toBe([
        MessageStaging::class,
        MessageStagingFailed::class,
    ]);
    expect($events[1]->exception)->toBe($caught);
});

test('emits no direct publication lifecycle before publication validation succeeds', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.enabled', false);
    $events = [];

    foreach ([MessagePublishing::class, MessagePublished::class, MessagePublicationFailed::class] as $eventClass) {
        Event::listen($eventClass, static function (object $event) use (&$events): void {
            $events[] = $event;
        });
    }

    // --- Act ---
    try {
        Spoolrail::publish('invalid.topic', Message::make('order.created', []));
    } catch (InvalidMessageException) {
    }

    // --- Assert ---
    expect($events)->toBe([]);
});

test('emits no direct publication lifecycle before retry configuration is valid', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.enabled', false);
    config()->set('spoolrail.publisher_retries.times', -1);
    $events = [];

    foreach ([MessagePublishing::class, MessagePublished::class, MessagePublicationFailed::class] as $eventClass) {
        Event::listen($eventClass, static function (object $event) use (&$events): void {
            $events[] = $event;
        });
    }

    // --- Act ---
    try {
        Spoolrail::publish('orders', Message::make('order.created', []));
    } catch (ConfigurationException) {
    }

    // --- Assert ---
    expect($events)->toBe([]);
});
