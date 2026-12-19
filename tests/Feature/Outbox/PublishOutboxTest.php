<?php

declare(strict_types=1);

use Carbon\CarbonImmutable;
use Illuminate\Cache\RateLimiter;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Log;
use Illuminate\Support\Facades\Schema;
use Illuminate\Support\Sleep;
use Spoolrail\Spoolrail\Contracts\Driver;
use Spoolrail\Spoolrail\Enums\PublicationOutcome;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\InvalidMessageException;
use Spoolrail\Spoolrail\Exceptions\OutboxException;
use Spoolrail\Spoolrail\Exceptions\PublicationException;
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\Message;
use Spoolrail\Spoolrail\MessageEnvelope;
use Spoolrail\Spoolrail\Outbox\OutboxAssignment;
use Spoolrail\Spoolrail\Outbox\OutboxLeaseStore;
use Spoolrail\Spoolrail\Outbox\OutboxPublication;
use Spoolrail\Spoolrail\Outbox\PublishOutbox;
use Spoolrail\Spoolrail\Tests\Concerns\InteractsWithOutbox;

uses(InteractsWithOutbox::class);

beforeEach(function (): void {
    config()->set('spoolrail.publisher_retries.times', 0);
});

afterEach(function (): void {
    CarbonImmutable::setTestNow();
    Sleep::fake(false);
});

test('publishes committed rows and removes them after broker acceptance', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.events', ['driver' => 'recording']);

    $publications = [];
    $driver = Mockery::mock(Driver::class);
    $driver->allows('consume');
    $driver->shouldReceive('publish')
        ->twice()
        ->andReturnUsing(function (string $topic, string $body, array $headers, ?string $orderingKey) use (&$publications): void {
            $publications[] = [
                'topic' => $topic,
                'message' => json_decode($body, true, flags: JSON_THROW_ON_ERROR),
                'headers' => $headers,
                'ordering_key' => $orderingKey,
            ];
        });

    $creations = 0;
    Spoolrail::extend('recording', function () use ($driver, &$creations): Driver {
        $creations++;

        return $driver;
    });

    $first = Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['order_id' => 41]),
    );
    $second = Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['order_id' => 42]),
        ['correlation-id' => 'order-42'],
        orderingKey: 'order:42',
    );

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
    expect($publications)->toBe([
        [
            'topic' => 'orders',
            'message' => [
                'id' => $first->id,
                'type' => 'order.created',
                'payload' => ['order_id' => 41],
                'published_at' => $first->publishedAt?->format('Y-m-d\TH:i:s.u\Z'),
            ],
            'headers' => [],
            'ordering_key' => null,
        ],
        [
            'topic' => 'orders',
            'message' => [
                'id' => $second->id,
                'type' => 'order.created',
                'payload' => ['order_id' => 42],
                'published_at' => $second->publishedAt?->format('Y-m-d\TH:i:s.u\Z'),
            ],
            'headers' => ['correlation-id' => 'order-42'],
            'ordering_key' => 'order:42',
        ],
    ]);
    expect($creations)->toBe(1);
    expect(DB::table('outbox_publications')->count())->toBe(0);
});

test('preserves empty object payloads and compacts stored JSON when dispatching from the outbox', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.events', ['driver' => 'recording']);
    CarbonImmutable::setTestNow('2026-08-06 10:11:12.345000 UTC');

    $bodies = [];
    $driver = Mockery::mock(Driver::class);
    $driver->allows('consume');
    $driver->shouldReceive('publish')
        ->twice()
        ->andReturnUsing(function (string $topic, string $body) use (&$bodies): void {
            $bodies[] = $body;
        });
    Spoolrail::extend('recording', static fn (): Driver => $driver);

    $empty = Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', []),
    );
    $stagedBody = (string) DB::table('outbox_publications')->sole()->message;

    DB::table('outbox_publications')->insert([
        'connection' => 'events',
        'topic' => 'orders',
        'message' => '{"id": "01890a5d-ac96-774b-bcd0-48f622f3e798", "type": "order.updated", "payload": {}, "published_at": "2026-08-06T10:11:12.345000Z"}',
        'headers' => '[]',
        'ordering_key' => null,
        'last_error' => null,
        'created_at' => now(),
        'updated_at' => now(),
    ]);

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
    expect($stagedBody)->toBe(
        '{"id":"'.$empty->id.'","type":"order.created","payload":{},"published_at":"2026-08-06T10:11:12.345000Z"}',
    );
    expect($bodies)->toBe([
        '{"id":"'.$empty->id.'","type":"order.created","payload":{},"published_at":"2026-08-06T10:11:12.345000Z"}',
        '{"id":"01890a5d-ac96-774b-bcd0-48f622f3e798","type":"order.updated","payload":{},"published_at":"2026-08-06T10:11:12.345000Z"}',
    ]);
    expect(DB::table('outbox_publications')->count())->toBe(0);
});

test('retries an outbox publication within the current dispatcher run', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.publisher_retries', [
        'times' => 2,
        'delay_milliseconds' => 0,
    ]);
    config()->set('spoolrail.connections.events', ['driver' => 'recovering']);

    $attempts = 0;
    $driver = Mockery::mock(Driver::class);
    $driver->allows('consume');
    $driver->expects('publish')
        ->times(3)
        ->andReturnUsing(function () use (&$attempts): void {
            $attempts++;

            if ($attempts < 3) {
                throw PublicationException::notSent(new RuntimeException('Broker unavailable.'));
            }
        });
    Spoolrail::extend('recovering', static fn (): Driver => $driver);

    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['order_id' => 42]),
    );

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
    expect($attempts)->toBe(3);
    expect(DB::table('outbox_publications')->count())->toBe(0);
});

test('finishes the current publication before stopping', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.events', ['driver' => 'stoppable']);

    $attempts = [];
    $publishOutbox = app(PublishOutbox::class);
    $driver = Mockery::mock(Driver::class);
    $driver->allows('consume');
    $driver->shouldReceive('publish')
        ->andReturnUsing(function (string $topic, string $body) use (&$attempts, $publishOutbox): void {
            $message = json_decode($body, true, flags: JSON_THROW_ON_ERROR);
            $attempts[] = [$topic, $message['payload']['sequence']];
            $publishOutbox->stop();
        });

    Spoolrail::extend('stoppable', static fn (): Driver => $driver);

    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['sequence' => 'first']),
    );
    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['sequence' => 'second']),
    );

    // --- Act ---
    $succeeded = $publishOutbox(currentOutboxAssignment());

    // --- Assert ---
    $pending = DB::table('outbox_publications')->orderBy('id')->get();

    expect($succeeded)->toBeTrue();
    expect($attempts)->toBe([['orders', 'first']]);
    expect($pending)->toHaveCount(1);
    expect(json_decode((string) $pending[0]->message, true, flags: JSON_THROW_ON_ERROR)['payload']['sequence'])
        ->toBe('second');
});

test('records a failed current publication before stopping', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.events', ['driver' => 'stoppable']);

    $attempts = [];
    $publishOutbox = app(PublishOutbox::class);
    $driver = Mockery::mock(Driver::class);
    $driver->allows('consume');
    $driver->shouldReceive('publish')
        ->andReturnUsing(function (string $topic, string $body) use (&$attempts, $publishOutbox): never {
            $message = json_decode($body, true, flags: JSON_THROW_ON_ERROR);
            $attempts[] = [$topic, $message['payload']['sequence']];
            $publishOutbox->stop();

            throw PublicationException::notSent(new RuntimeException('Broker unavailable.'));
        });

    Spoolrail::extend('stoppable', static fn (): Driver => $driver);

    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['sequence' => 'failed']),
    );
    Spoolrail::connection('events')->publish(
        'returns',
        Message::make('return.created', ['sequence' => 'unattempted']),
    );

    // --- Act ---
    $succeeded = $publishOutbox(currentOutboxAssignment());

    // --- Assert ---
    $pending = DB::table('outbox_publications')->orderBy('id')->get();

    expect($succeeded)->toBeFalse();
    expect($attempts)->toBe([['orders', 'failed']]);
    expect($pending)->toHaveCount(2);
    expect($pending[0]->last_error)->toBe('Broker unavailable.');
    expect($pending[1]->last_error)->toBeNull();
});

test('stops retrying and skips backoff sleep when a stop signal arrives during an attempt', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.publisher_retries', [
        'times' => 2,
        'delay_milliseconds' => 1000,
    ]);
    config()->set('spoolrail.connections.events', ['driver' => 'stoppable']);
    Sleep::fake();

    $attempts = 0;
    $publishOutbox = app(PublishOutbox::class);
    $driver = Mockery::mock(Driver::class);
    $driver->allows('consume');
    $driver->expects('publish')
        ->once()
        ->andReturnUsing(function () use (&$attempts, $publishOutbox): never {
            $attempts++;
            $publishOutbox->stop();

            throw PublicationException::notSent(new RuntimeException('Broker unavailable.'));
        });

    Spoolrail::extend('stoppable', static fn (): Driver => $driver);

    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['order_id' => 42]),
    );

    // --- Act ---
    $succeeded = $publishOutbox(currentOutboxAssignment());

    // --- Assert ---
    expect($succeeded)->toBeFalse();
    expect($attempts)->toBe(1);
    Sleep::assertNeverSlept();
    expect(DB::table('outbox_publications')->sole()->last_error)->toBe('Broker unavailable.');
});

test('stops retrying when a stop signal arrives during the retry backoff sleep', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.publisher_retries', [
        'times' => 2,
        'delay_milliseconds' => 1000,
    ]);
    config()->set('spoolrail.connections.events', ['driver' => 'stoppable']);
    Sleep::fake();

    $publishOutbox = app(PublishOutbox::class);
    Sleep::whenFakingSleep(function () use ($publishOutbox): void {
        $publishOutbox->stop();
    });

    $attempts = 0;
    $driver = Mockery::mock(Driver::class);
    $driver->allows('consume');
    $driver->expects('publish')
        ->once()
        ->andReturnUsing(function () use (&$attempts): never {
            $attempts++;

            throw PublicationException::notSent(new RuntimeException('Broker unavailable.'));
        });

    Spoolrail::extend('stoppable', static fn (): Driver => $driver);

    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['order_id' => 42]),
    );

    // --- Act ---
    $succeeded = $publishOutbox(currentOutboxAssignment());

    // --- Assert ---
    expect($succeeded)->toBeFalse();
    expect($attempts)->toBe(1);
    Sleep::assertSleptTimes(1);
    expect(DB::table('outbox_publications')->sole()->last_error)->toBe('Broker unavailable.');
});

test('renews the outbox lease between publication retry attempts', function (): void {
    // --- Arrange ---
    CarbonImmutable::setTestNow('2026-08-06 12:00:00 UTC');
    config()->set('spoolrail.publisher_retries', [
        'times' => 1,
        'delay_milliseconds' => 0,
    ]);
    config()->set('spoolrail.connections.events', ['driver' => 'slow_retry']);

    $attempts = 0;
    $expiryOnFirstAttempt = null;
    $expiryOnSecondAttempt = null;
    $driver = Mockery::mock(Driver::class);
    $driver->allows('consume');
    $driver->expects('publish')
        ->twice()
        ->andReturnUsing(function () use (&$attempts, &$expiryOnFirstAttempt, &$expiryOnSecondAttempt): void {
            $attempts++;

            if ($attempts === 1) {
                $expiryOnFirstAttempt = (int) DB::table('outbox_locks')
                    ->where('name', OutboxLeaseStore::LOCK_NAME)
                    ->value('expires_at');
                CarbonImmutable::setTestNow('2026-08-06 12:00:45 UTC');

                throw PublicationException::notSent(new RuntimeException('Broker timed out.'));
            }

            $expiryOnSecondAttempt = (int) DB::table('outbox_locks')
                ->where('name', OutboxLeaseStore::LOCK_NAME)
                ->value('expires_at');
        });
    Spoolrail::extend('slow_retry', static fn (): Driver => $driver);

    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['order_id' => 42]),
    );

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
    expect($expiryOnSecondAttempt)->toBeGreaterThan($expiryOnFirstAttempt);
    expect(DB::table('outbox_publications')->count())->toBe(0);
});

test('skips publishing while another dispatcher holds the outbox lease and resumes once it expires', function (): void {
    // --- Arrange ---
    CarbonImmutable::setTestNow('2026-08-06 12:00:00 UTC');
    config()->set('spoolrail.connections.events', ['driver' => 'recording']);

    $published = 0;
    $driver = Mockery::mock(Driver::class);
    $driver->allows('consume');
    $driver->expects('publish')
        ->once()
        ->andReturnUsing(function () use (&$published): void {
            $published++;
        });
    Spoolrail::extend('recording', static fn (): Driver => $driver);

    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['order_id' => 42]),
    );

    DB::table('outbox_locks')->insert([
        'name' => OutboxLeaseStore::LOCK_NAME,
        'owner' => 'other-dispatcher',
        'expires_at' => CarbonImmutable::parse('2026-08-06 12:01:00 UTC')->getTimestamp(),
    ]);

    // --- Act ---
    $skippedExitCode = $this->artisan('spoolrail:publish')->run();
    $pendingWhileLocked = DB::table('outbox_publications')->count();

    CarbonImmutable::setTestNow('2026-08-06 12:01:00 UTC');
    $resumedExitCode = $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    $leaseRow = DB::table('outbox_locks')->where('name', OutboxLeaseStore::LOCK_NAME)->sole();

    expect($skippedExitCode)->toBe(0);
    expect($pendingWhileLocked)->toBe(1);
    expect($resumedExitCode)->toBe(0);
    expect($published)->toBe(1);
    expect(DB::table('outbox_publications')->count())->toBe(0);
    expect((int) $leaseRow->expires_at)->toBe(0);
});

test('does not touch the outbox lease table when no publications are pending', function (): void {
    // --- Act ---
    $exitCode = $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
    expect(DB::table('outbox_locks')->count())->toBe(0);
});

test('renews the outbox lease during a long serial drain and stops when the lease is lost', function (): void {
    // --- Arrange ---
    CarbonImmutable::setTestNow('2026-08-06 12:00:00 UTC');
    config()->set('spoolrail.connections.events', ['driver' => 'draining']);

    $published = [];
    $renewedExpiry = null;
    $replacementExpiry = CarbonImmutable::parse('2026-08-06 12:10:00 UTC')->getTimestamp();

    $driver = Mockery::mock(Driver::class);
    $driver->allows('consume');
    $driver->shouldReceive('publish')
        ->twice()
        ->andReturnUsing(function (string $topic, string $body) use (&$published, &$renewedExpiry, $replacementExpiry): void {
            $message = json_decode($body, true, flags: JSON_THROW_ON_ERROR);
            $sequence = $message['payload']['sequence'];
            $published[] = $sequence;

            if ($sequence === 'first') {
                CarbonImmutable::setTestNow('2026-08-06 12:00:25 UTC');
            }

            if ($sequence === 'second') {
                $renewedExpiry = (int) DB::table('outbox_locks')
                    ->where('name', OutboxLeaseStore::LOCK_NAME)
                    ->value('expires_at');

                DB::table('outbox_locks')
                    ->where('name', OutboxLeaseStore::LOCK_NAME)
                    ->update([
                        'owner' => 'replacement-dispatcher',
                        'expires_at' => $replacementExpiry,
                    ]);

                CarbonImmutable::setTestNow('2026-08-06 12:00:50 UTC');
            }
        });
    Spoolrail::extend('draining', static fn (): Driver => $driver);

    foreach (['first', 'second', 'third'] as $sequence) {
        Spoolrail::connection('events')->publish(
            'orders',
            Message::make('order.created', ['sequence' => $sequence]),
        );
    }

    Log::shouldReceive('warning')
        ->once()
        ->with('Spoolrail lost the outbox dispatch lease and is stopping the current run.');

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    $leaseRow = DB::table('outbox_locks')->where('name', OutboxLeaseStore::LOCK_NAME)->sole();
    $remaining = DB::table('outbox_publications')->sole();

    expect($exitCode)->toBe(0);
    expect($published)->toBe(['first', 'second']);
    expect($renewedExpiry)->toBeGreaterThan(CarbonImmutable::parse('2026-08-06 12:00:25 UTC')->getTimestamp());
    expect(json_decode((string) $remaining->message, true, flags: JSON_THROW_ON_ERROR)['payload']['sequence'])
        ->toBe('third');
    expect($leaseRow->owner)->toBe('replacement-dispatcher');
    expect((int) $leaseRow->expires_at)->toBe($replacementExpiry);
});

test('blocks a failed lane while publishing unrelated lanes and returns failure', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.events', ['driver' => 'selective']);

    $attempts = [];
    $driver = Mockery::mock(Driver::class);
    $driver->allows('consume');
    $driver->shouldReceive('publish')
        ->andReturnUsing(function (string $topic, string $body) use (&$attempts): void {
            $message = json_decode($body, true, flags: JSON_THROW_ON_ERROR);
            $attempts[] = [$topic, $message['payload']['sequence']];

            if ($message['payload']['sequence'] === 'orders-1') {
                throw PublicationException::notSent(new RuntimeException('Broker unavailable.'));
            }
        });

    Spoolrail::extend('selective', static fn (): Driver => $driver);

    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['sequence' => 'orders-1']),
        orderingKey: 'order:41',
    );
    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['sequence' => 'orders-2']),
        orderingKey: 'order:42',
    );
    Spoolrail::connection('events')->publish(
        'returns',
        Message::make('return.created', ['sequence' => 'returns-1']),
    );

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    $pending = DB::table('outbox_publications')->orderBy('id')->get();

    expect($exitCode)->toBe(1);
    expect($attempts)->toBe([
        ['orders', 'orders-1'],
        ['returns', 'returns-1'],
    ]);
    expect($pending)->toHaveCount(2);
    expect($pending[0]->last_error)->toBe('Broker unavailable.');
    expect($pending[1]->last_error)->toBeNull();
});

test('attempts fresh lane heads before retrying known failures', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.events', ['driver' => 'selective']);

    $attempts = [];
    $driver = Mockery::mock(Driver::class);
    $driver->allows('consume');
    $driver->shouldReceive('publish')
        ->andReturnUsing(function (string $topic, string $body) use (&$attempts): void {
            $message = json_decode($body, true, flags: JSON_THROW_ON_ERROR);
            $attempts[] = [$topic, $message['payload']['sequence']];

            if ($topic === 'orders') {
                throw PublicationException::notSent(new RuntimeException('Broker unavailable.'));
            }
        });

    Spoolrail::extend('selective', static fn (): Driver => $driver);

    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['sequence' => 'known-failure']),
    );
    $this->artisan('spoolrail:publish')->run();
    $attempts = [];

    Spoolrail::connection('events')->publish(
        'returns',
        Message::make('return.created', ['sequence' => 'fresh']),
    );

    // --- Act ---
    $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    expect($attempts)->toBe([
        ['returns', 'fresh'],
        ['orders', 'known-failure'],
    ]);
});

test('leaves rows staged during dispatch for the next bounded run', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.events', ['driver' => 'staging']);

    $attemptedMessageIds = [];
    $stagedDuringDispatch = null;
    $driver = Mockery::mock(Driver::class);
    $driver->allows('consume');
    $driver->shouldReceive('publish')
        ->andReturnUsing(function (string $topic, string $body) use (&$attemptedMessageIds, &$stagedDuringDispatch): void {
            $message = json_decode($body, true, flags: JSON_THROW_ON_ERROR);
            $attemptedMessageIds[] = $message['id'];

            if (! $stagedDuringDispatch instanceof Message) {
                $stagedDuringDispatch = Spoolrail::connection('events')->publish(
                    'orders',
                    Message::make('order.created', ['sequence' => 'later']),
                );
            }
        });

    Spoolrail::extend('staging', static fn (): Driver => $driver);

    $initial = Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['sequence' => 'initial']),
    );

    // --- Act ---
    $firstExitCode = $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    expect($firstExitCode)->toBe(0);
    expect($attemptedMessageIds)->toBe([$initial->id]);
    expect(DB::table('outbox_publications')->count())->toBe(1);

    // --- Act ---
    $secondExitCode = $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    expect($secondExitCode)->toBe(0);
    expect($attemptedMessageIds)->toBe([$initial->id, $stagedDuringDispatch->id]);
    expect(DB::table('outbox_publications')->count())->toBe(0);
});

test('resolves the stored connection name from current configuration', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.events', ['driver' => 'retired']);

    Spoolrail::extend(
        'retired',
        static fn (): never => throw new RuntimeException('The retired connection was resolved.'),
    );

    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['order_id' => 42]),
    );

    config()->set('spoolrail.connections.events', ['driver' => 'current']);

    $published = 0;
    $driver = Mockery::mock(Driver::class);
    $driver->allows('consume');
    $driver->expects('publish')
        ->once()
        ->andReturnUsing(function () use (&$published): void {
            $published++;
        });

    Spoolrail::extend('current', static fn (): Driver => $driver);

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
    expect($published)->toBe(1);
    expect(DB::table('outbox_publications')->count())->toBe(0);
});

test('stores a single-line failure summary limited to five hundred characters', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.events', ['driver' => 'failing']);

    $driver = Mockery::mock(Driver::class);
    $driver->allows('consume');
    $driver->expects('publish')
        ->once()
        ->andThrow(new RuntimeException(str_repeat('x', 300)."\n".str_repeat('y', 300)));

    Spoolrail::extend('failing', static fn (): Driver => $driver);
    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['order_id' => 42]),
    );

    // --- Act ---
    $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    $summary = DB::table('outbox_publications')->sole()->last_error;

    expect(strlen((string) $summary))->toBe(500);
    expect($summary)->not->toContain("\n");
    expect($summary)->toStartWith(str_repeat('x', 300).' ');
});

test('reports every failed attempt when the reporting cache is unavailable', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.events', ['driver' => 'failing']);

    $driver = Mockery::mock(Driver::class);
    $driver->allows('consume');
    $driver->shouldReceive('publish')
        ->twice()
        ->andThrow(PublicationException::notSent(new RuntimeException('Broker unavailable.')));

    Spoolrail::extend('failing', static fn (): Driver => $driver);
    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['order_id' => 42]),
    );

    $limiter = Mockery::mock(RateLimiter::class);
    $limiter->shouldReceive('attempt')
        ->twice()
        ->andThrow(new RuntimeException('Cache unavailable.'));
    app()->instance(RateLimiter::class, $limiter);

    $handler = Mockery::mock(ExceptionHandler::class);
    $handler->expects('report')->twice();
    app()->instance(ExceptionHandler::class, $handler);

    // --- Act ---
    $firstExitCode = $this->artisan('spoolrail:publish')->run();
    $secondExitCode = $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    expect($firstExitCode)->toBe(1);
    expect($secondExitCode)->toBe(1);
    expect(DB::table('outbox_publications')->count())->toBe(1);
});

test('throttles contextual failure reports per row', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.events', ['driver' => 'failing']);

    $driver = Mockery::mock(Driver::class);
    $driver->allows('consume');
    $driver->shouldReceive('publish')
        ->twice()
        ->andThrow(PublicationException::outcomeUnknown(
            new RuntimeException("Confirmation timed out.\nAwaiting broker."),
        ));

    Spoolrail::extend('failing', static fn (): Driver => $driver);

    $message = Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['order_id' => 42]),
    );
    $rowId = DB::table('outbox_publications')->sole()->id;

    $reported = [];
    $handler = Mockery::mock(ExceptionHandler::class);
    $handler->shouldReceive('report')
        ->once()
        ->andReturnUsing(function (OutboxException $exception) use (&$reported): void {
            $reported[] = $exception;
        });
    app()->instance(ExceptionHandler::class, $handler);

    // --- Act ---
    CarbonImmutable::setTestNow('2026-08-06 12:00:00 UTC');
    $firstExitCode = $this->artisan('spoolrail:publish')->run();
    $firstUpdatedAt = DB::table('outbox_publications')->sole()->updated_at;
    CarbonImmutable::setTestNow('2026-08-06 12:00:01 UTC');
    $secondExitCode = $this->artisan('spoolrail:publish')->run();
    $secondRow = DB::table('outbox_publications')->sole();

    // --- Assert ---
    expect($firstExitCode)->toBe(1);
    expect($secondExitCode)->toBe(1);
    expect($secondRow->last_error)
        ->toBe('Confirmation timed out. Awaiting broker.');
    expect($secondRow->updated_at)->not->toBe($firstUpdatedAt);
    expect($reported)->toHaveCount(1);
    expect($reported[0]->outboxId)->toBe($rowId);
    expect($reported[0]->messageId)->toBe($message->id);
    expect($reported[0]->connectionName)->toBe('events');
    expect($reported[0]->topic)->toBe('orders');
    expect($reported[0]->outcome)->toBe(PublicationOutcome::Unknown);
    expect($reported[0]->context())->toBe([
        'spoolrail_outbox_id' => $rowId,
        'spoolrail_message_id' => $message->id,
        'spoolrail_connection' => 'events',
        'spoolrail_topic' => 'orders',
        'spoolrail_publication_outcome' => 'Unknown',
    ]);
    expect($reported[0]->getPrevious())->toBeInstanceOf(PublicationException::class);
});

test('logs recovery after deleting a previously failed row', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.events', ['driver' => 'recovering']);

    $attempt = 0;
    $driver = Mockery::mock(Driver::class);
    $driver->allows('consume');
    $driver->shouldReceive('publish')
        ->twice()
        ->andReturnUsing(function () use (&$attempt): void {
            $attempt++;

            if ($attempt === 1) {
                throw PublicationException::notSent(new RuntimeException('Broker unavailable.'));
            }
        });

    Spoolrail::extend('recovering', static fn (): Driver => $driver);

    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['order_id' => 42]),
    );
    $rowId = DB::table('outbox_publications')->sole()->id;

    $handler = Mockery::mock(ExceptionHandler::class);
    $handler->allows('report');
    app()->instance(ExceptionHandler::class, $handler);

    Log::shouldReceive('notice')
        ->once()
        ->withArgs(function (string $message, array $context) use ($rowId): bool {
            expect(DB::table('outbox_publications')->where('id', $rowId)->doesntExist())->toBeTrue();
            expect($message)->toBe('Spoolrail outbox publication recovered.');
            expect($context['outbox_id'])->toBe($rowId);

            return true;
        });

    // --- Act ---
    $firstExitCode = $this->artisan('spoolrail:publish')->run();
    $secondExitCode = $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    expect($firstExitCode)->toBe(1);
    expect($secondExitCode)->toBe(0);
});

test('disables exception throttling when outbox exception cooldown is zero', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.exception_cooldown', 0);
    config()->set('spoolrail.connections.events', ['driver' => 'failing']);

    $driver = Mockery::mock(Driver::class);
    $driver->allows('consume');
    $driver->shouldReceive('publish')
        ->twice()
        ->andThrow(PublicationException::notSent(new RuntimeException('Broker unavailable.')));

    Spoolrail::extend('failing', static fn (): Driver => $driver);
    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['order_id' => 42]),
    );

    $handler = Mockery::mock(ExceptionHandler::class);
    $handler->expects('report')->twice();
    app()->instance(ExceptionHandler::class, $handler);

    // --- Act ---
    $firstExitCode = $this->artisan('spoolrail:publish')->run();
    $secondExitCode = $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    expect($firstExitCode)->toBe(1);
    expect($secondExitCode)->toBe(1);
});

test('rejects invalid outbox exception cooldown in PublishOutbox', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.exception_cooldown', -1);

    // --- Act / Assert ---
    expect(fn () => app(PublishOutbox::class)(new OutboxAssignment(1, [1])))
        ->toThrow(
            ConfigurationException::class,
            'Spoolrail outbox exception cooldown must be a non-negative integer.',
        );
});

test('skips a lane head that disappears before reloading without advancing the lane', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.events', ['driver' => 'array']);

    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['sequence' => 'first']),
    );
    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['sequence' => 'second']),
    );

    $assignment = currentOutboxAssignment();
    $firstRowId = $assignment->laneHeadIds[0];

    OutboxPublication::retrieved(function (OutboxPublication $row) use ($firstRowId): void {
        static $deleted = false;

        if (! $deleted && $row->id === $firstRowId && ! array_key_exists('topic', $row->getAttributes())) {
            $deleted = true;
            DB::table('outbox_publications')->where('id', $firstRowId)->delete();
        }
    });

    try {
        // --- Act ---
        $succeeded = app(PublishOutbox::class)($assignment);

        // --- Assert ---
        expect($succeeded)->toBeTrue();
        expect(DB::table('outbox_publications')->count())->toBe(1);
    } finally {
        OutboxPublication::flushEventListeners();
    }
});

test('isolates corrupt stored rows and reports OutboxException without crashing sibling lanes', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.events', ['driver' => 'recording']);

    $publishedTopics = [];
    $driver = Mockery::mock(Driver::class);
    $driver->allows('consume');
    $driver->expects('publish')
        ->once()
        ->andReturnUsing(function (string $topic) use (&$publishedTopics): void {
            $publishedTopics[] = $topic;
        });
    Spoolrail::extend('recording', static fn (): Driver => $driver);

    $corruptId = DB::table('outbox_publications')->insertGetId([
        'connection' => 'events',
        'topic' => 'orders',
        'message' => '"corrupt"',
        'headers' => '[]',
        'ordering_key' => null,
        'last_error' => null,
        'created_at' => now(),
        'updated_at' => now(),
    ]);

    Spoolrail::connection('events')->publish(
        'returns',
        Message::make('return.created', ['order_id' => 42]),
    );

    $reported = [];
    $handler = Mockery::mock(ExceptionHandler::class);
    $handler->expects('report')
        ->once()
        ->andReturnUsing(function (OutboxException $exception) use (&$reported): void {
            $reported[] = $exception;
        });
    app()->instance(ExceptionHandler::class, $handler);

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    expect($exitCode)->toBe(1);
    expect($publishedTopics)->toBe(['returns']);
    expect($reported)->toHaveCount(1);
    expect($reported[0]->outboxId)->toBe($corruptId);
    expect($reported[0]->messageId)->toBeNull();
    expect($reported[0]->outcome)->toBeNull();
    expect($reported[0]->getPrevious())->toBeInstanceOf(InvalidMessageException::class);
});

test('reports post-publish deletion failure without calling recordFailure and halts only that lane', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.events', ['driver' => 'recording']);

    $publishedTopics = [];
    $driver = Mockery::mock(Driver::class);
    $driver->allows('consume');
    $driver->expects('publish')
        ->twice()
        ->andReturnUsing(function (string $topic) use (&$publishedTopics): void {
            $publishedTopics[] = $topic;
        });
    Spoolrail::extend('recording', static fn (): Driver => $driver);

    $firstMessage = Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['sequence' => 'first']),
    );
    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['sequence' => 'second']),
    );
    Spoolrail::connection('events')->publish(
        'returns',
        Message::make('return.created', ['sequence' => 'returns-1']),
    );

    $firstRowId = (int) DB::table('outbox_publications')
        ->where('topic', 'orders')
        ->min('id');

    OutboxPublication::deleting(function (OutboxPublication $row) use ($firstRowId): void {
        if ($row->id === $firstRowId) {
            throw new RuntimeException('Database delete failed.');
        }
    });

    $reported = [];
    $handler = Mockery::mock(ExceptionHandler::class);
    $handler->expects('report')
        ->once()
        ->andReturnUsing(function (OutboxException $exception) use (&$reported): void {
            $reported[] = $exception;
        });
    app()->instance(ExceptionHandler::class, $handler);

    try {
        // --- Act ---
        $exitCode = $this->artisan('spoolrail:publish')->run();

        // --- Assert ---
        $firstRow = DB::table('outbox_publications')->where('id', $firstRowId)->sole();

        expect($exitCode)->toBe(1);
        expect($publishedTopics)->toBe(['orders', 'returns']);
        expect($firstRow->last_error)->toBeNull();
        expect(DB::table('outbox_publications')->where('topic', 'orders')->count())->toBe(2);
        expect(DB::table('outbox_publications')->where('topic', 'returns')->count())->toBe(0);
        expect($reported)->toHaveCount(1);
        expect($reported[0]->outboxId)->toBe($firstRowId);
        expect($reported[0]->messageId)->toBe($firstMessage->id);
        expect($reported[0]->getMessage())->toContain('could not delete the outbox row');
        expect($reported[0]->getPrevious()?->getMessage())->toBe('Database delete failed.');
    } finally {
        OutboxPublication::flushEventListeners();
    }
});

test('reads pending rows from the write connection when a read replica lags', function (): void {
    // --- Arrange ---
    config()->set('database.connections.replicated', [
        'driver' => 'sqlite',
        'read' => ['database' => ':memory:'],
        'write' => ['database' => ':memory:'],
        'prefix' => '',
        'sticky' => false,
    ]);
    config()->set('spoolrail.outbox.database_connection', 'replicated');
    config()->set('spoolrail.connections.events', ['driver' => 'recording']);
    DB::purge('replicated');
    $this->migrateOutbox();

    $publications = [];
    $driver = Mockery::mock(Driver::class);
    $driver->expects('publish')
        ->twice()
        ->andReturnUsing(function (string $topic, string $body) use (&$publications): void {
            $message = json_decode($body, true, flags: JSON_THROW_ON_ERROR);
            $publications[] = [$topic, $message['payload']['sequence']];

            if (count($publications) > 2) {
                throw new RuntimeException('Unexpected repeated publication.');
            }
        });
    Spoolrail::extend('recording', static fn (): Driver => $driver);

    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['sequence' => 'first']),
    );
    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['sequence' => 'second']),
    );

    $staleMessage = Message::make('order.created', ['sequence' => 'stale'])
        ->withPublishedAt(CarbonImmutable::parse('2026-08-06 12:00:00.000 UTC'));
    $replicated = DB::connection('replicated');
    $schemaSql = (string) $replicated->getPdo()
        ->query("SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'outbox_publications'")
        ->fetchColumn();
    $readPdo = $replicated->getReadPdo();
    $readPdo->exec($schemaSql);
    $readPdo->prepare(
        'INSERT INTO outbox_publications (id, connection, topic, message, headers, ordering_key, last_error, created_at, updated_at)
         VALUES (1, ?, ?, ?, ?, NULL, NULL, ?, ?)',
    )->execute([
        'events',
        'orders',
        (new MessageEnvelope)->encode($staleMessage),
        '[]',
        '2026-08-06 12:00:00',
        '2026-08-06 12:00:00',
    ]);

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
    expect($publications)->toBe([
        ['orders', 'first'],
        ['orders', 'second'],
    ]);
    expect($replicated->table('outbox_publications')->useWritePdo()->count())->toBe(0);
});

test('stages, leases, and publishes using configured outbox tables', function (): void {
    // --- Arrange ---
    CarbonImmutable::setTestNow('2026-08-06 12:00:00 UTC');
    Schema::drop('outbox_publications');
    Schema::drop('outbox_locks');
    config()->set('spoolrail.outbox.table_names.publications', 'billing_outbox_publications');
    config()->set('spoolrail.outbox.table_names.locks', 'billing_outbox_locks');
    config()->set('spoolrail.connections.events', ['driver' => 'recording']);
    $this->migrateOutbox();

    $publications = [];
    $firstLeaseExpiry = null;
    $secondLeaseExpiry = null;
    $driver = Mockery::mock(Driver::class);
    $driver->expects('publish')
        ->twice()
        ->andReturnUsing(function (string $topic, string $body) use (&$publications, &$firstLeaseExpiry, &$secondLeaseExpiry): void {
            $message = json_decode($body, true, flags: JSON_THROW_ON_ERROR);
            $publications[] = [$topic, $message['payload']['sequence']];

            if ($firstLeaseExpiry === null) {
                $firstLeaseExpiry = (int) DB::table('billing_outbox_locks')
                    ->where('name', OutboxLeaseStore::LOCK_NAME)
                    ->value('expires_at');
                CarbonImmutable::setTestNow('2026-08-06 12:00:25 UTC');

                return;
            }

            $secondLeaseExpiry = (int) DB::table('billing_outbox_locks')
                ->where('name', OutboxLeaseStore::LOCK_NAME)
                ->value('expires_at');
        });
    Spoolrail::extend('recording', static fn (): Driver => $driver);

    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['sequence' => 'first']),
    );
    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['sequence' => 'second']),
    );

    $stagedCount = DB::table('billing_outbox_publications')->count();

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:publish')->run();

    // --- Assert ---
    $releasedLease = DB::table('billing_outbox_locks')
        ->where('name', OutboxLeaseStore::LOCK_NAME)
        ->sole();

    expect($exitCode)->toBe(0);
    expect($stagedCount)->toBe(2);
    expect($publications)->toBe([
        ['orders', 'first'],
        ['orders', 'second'],
    ]);
    expect($firstLeaseExpiry)->toBeGreaterThan(0);
    expect($secondLeaseExpiry)->toBeGreaterThan($firstLeaseExpiry);
    expect(DB::table('billing_outbox_publications')->count())->toBe(0);
    expect($releasedLease->owner)->toBeNull();
    expect((int) $releasedLease->expires_at)->toBe(0);
});

test('rejects an invalid outbox lock table name when dispatching', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.events', ['driver' => 'array']);
    Spoolrail::connection('events')->publish(
        'orders',
        Message::make('order.created', ['order_id' => 42]),
    );
    config()->set('spoolrail.outbox.table_names.locks', '');

    // --- Act / Assert ---
    $this->artisan('spoolrail:publish')
        ->expectsOutputToContain('Spoolrail outbox table name [locks] must be a non-empty string.')
        ->assertExitCode(1);

    expect(DB::table('outbox_publications')->count())->toBe(1);
});

function currentOutboxAssignment(): OutboxAssignment
{
    $highestPublicationId = OutboxPublication::highestId();

    if ($highestPublicationId === null) {
        throw new LogicException('Expected pending outbox publications.');
    }

    return OutboxAssignment::fromLanes(
        $highestPublicationId,
        OutboxPublication::lanesThrough($highestPublicationId),
    );
}
