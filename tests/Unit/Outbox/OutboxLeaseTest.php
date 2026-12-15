<?php

declare(strict_types=1);

use Carbon\CarbonImmutable;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Schema;
use Spoolrail\Spoolrail\Outbox\OutboxLease;
use Spoolrail\Spoolrail\Outbox\OutboxLeaseStore;
use Spoolrail\Spoolrail\Tests\Concerns\InteractsWithOutbox;

uses(InteractsWithOutbox::class);

afterEach(function (): void {
    CarbonImmutable::setTestNow();
});

test('acquires, renews past the interval, and releases the lease by owner', function (): void {
    // --- Arrange ---
    CarbonImmutable::setTestNow('2026-08-06 12:00:00 UTC');
    $store = app(OutboxLeaseStore::class);
    $ttl = $store->ttlSeconds();

    // --- Act ---
    $lease = $store->acquire();
    $initialRow = DB::table(OutboxLeaseStore::TABLE)->where('name', OutboxLeaseStore::LOCK_NAME)->sole();

    CarbonImmutable::setTestNow('2026-08-06 12:00:10 UTC');
    $renewedEarly = $lease?->renewIfDue();
    $rowBeforeInterval = DB::table(OutboxLeaseStore::TABLE)->where('name', OutboxLeaseStore::LOCK_NAME)->sole();

    CarbonImmutable::setTestNow('2026-08-06 12:00:25 UTC');
    $renewedAtInterval = $lease?->renewIfDue();
    $renewedRow = DB::table(OutboxLeaseStore::TABLE)->where('name', OutboxLeaseStore::LOCK_NAME)->sole();

    $lease?->release();
    $releasedRow = DB::table(OutboxLeaseStore::TABLE)->where('name', OutboxLeaseStore::LOCK_NAME)->sole();

    // --- Assert ---
    expect($lease)->toBeInstanceOf(OutboxLease::class);
    expect($initialRow->owner)->not->toBeNull();
    expect((int) $initialRow->expires_at)->toBe(CarbonImmutable::parse('2026-08-06 12:00:00 UTC')->getTimestamp() + $ttl);
    expect($renewedEarly)->toBeTrue();
    expect((int) $rowBeforeInterval->expires_at)->toBe((int) $initialRow->expires_at);
    expect($renewedAtInterval)->toBeTrue();
    expect((int) $renewedRow->expires_at)->toBe(CarbonImmutable::parse('2026-08-06 12:00:25 UTC')->getTimestamp() + $ttl);
    expect($releasedRow->owner)->toBeNull();
    expect((int) $releasedRow->expires_at)->toBe(0);
});

test('rejects acquisition while an unexpired lease is held and takes over once it expires', function (): void {
    // --- Arrange ---
    CarbonImmutable::setTestNow('2026-08-06 12:00:00 UTC');
    $store = app(OutboxLeaseStore::class);
    $ttl = $store->ttlSeconds();

    expect($store->acquire())->toBeInstanceOf(OutboxLease::class);

    // --- Act ---
    CarbonImmutable::setTestNow('2026-08-06 12:00:30 UTC');
    $acquiredWhileActive = $store->acquire();

    CarbonImmutable::setTestNow(CarbonImmutable::parse('2026-08-06 12:00:00 UTC')->addSeconds($ttl));
    $acquiredAfterExpiry = $store->acquire();

    // --- Assert ---
    expect($acquiredWhileActive)->toBeNull();
    expect($acquiredAfterExpiry)->toBeInstanceOf(OutboxLease::class);
});

test('stops renewal and preserves the replacement owner when a lease is taken over', function (): void {
    // --- Arrange ---
    CarbonImmutable::setTestNow('2026-08-06 12:00:00 UTC');
    $lease = app(OutboxLeaseStore::class)->acquire();
    expect($lease)->toBeInstanceOf(OutboxLease::class);

    $replacementExpiry = CarbonImmutable::parse('2026-08-06 12:05:00 UTC')->getTimestamp();
    DB::table(OutboxLeaseStore::TABLE)
        ->where('name', OutboxLeaseStore::LOCK_NAME)
        ->update([
            'owner' => 'replacement-owner',
            'expires_at' => $replacementExpiry,
        ]);

    // --- Act ---
    CarbonImmutable::setTestNow('2026-08-06 12:00:25 UTC');
    $renewed = $lease->renewIfDue();
    $lease->release();

    // --- Assert ---
    $row = DB::table(OutboxLeaseStore::TABLE)->where('name', OutboxLeaseStore::LOCK_NAME)->sole();

    expect($renewed)->toBeFalse();
    expect($row->owner)->toBe('replacement-owner');
    expect((int) $row->expires_at)->toBe($replacementExpiry);
});

test('throttles retries on transient renewal errors and stops at the safety margin before expiry', function (): void {
    // --- Arrange ---
    CarbonImmutable::setTestNow('2026-08-06 12:00:00 UTC');
    $store = app(OutboxLeaseStore::class);
    $ttl = $store->ttlSeconds();
    $lease = $store->acquire();
    expect($lease)->toBeInstanceOf(OutboxLease::class);

    Schema::drop(OutboxLeaseStore::TABLE);

    // --- Act ---
    CarbonImmutable::setTestNow('2026-08-06 12:00:25 UTC');
    $continuedWithinMargin = $lease->renewIfDue();

    DB::flushQueryLog();
    DB::enableQueryLog();
    CarbonImmutable::setTestNow('2026-08-06 12:00:27 UTC');
    $throttledDuringCooldown = $lease->renewIfDue();
    $queriesDuringCooldown = DB::getQueryLog();
    DB::disableQueryLog();

    CarbonImmutable::setTestNow(CarbonImmutable::parse('2026-08-06 12:00:00 UTC')->addSeconds($ttl - 15));
    $stoppedNearExpiry = $lease->renewIfDue();

    // --- Assert ---
    expect($continuedWithinMargin)->toBeTrue();
    expect($throttledDuringCooldown)->toBeTrue();
    expect($queriesDuringCooldown)->toBe([]);
    expect($stoppedNearExpiry)->toBeFalse();
});

test('stops continuing when a transient renewal error finishes past the safety margin', function (): void {
    // --- Arrange ---
    CarbonImmutable::setTestNow('2026-08-06 12:00:00 UTC');
    $store = app(OutboxLeaseStore::class);
    $ttl = $store->ttlSeconds();
    $lease = $store->acquire();
    expect($lease)->toBeInstanceOf(OutboxLease::class);

    $failed = false;
    DB::beforeExecuting(function (string $query) use (&$failed, $ttl): void {
        if ($failed || ! str_contains($query, OutboxLeaseStore::TABLE)) {
            return;
        }

        $failed = true;
        CarbonImmutable::setTestNow(CarbonImmutable::parse('2026-08-06 12:00:00 UTC')->addSeconds($ttl - 15));

        throw new RuntimeException('Database renewal timed out.');
    });

    // --- Act ---
    CarbonImmutable::setTestNow(CarbonImmutable::parse('2026-08-06 12:00:00 UTC')->addSeconds($ttl - 20));
    $continued = $lease->renewIfDue();

    // --- Assert ---
    expect($failed)->toBeTrue();
    expect($continued)->toBeFalse();
});

test('stops continuing when a slow renewal succeeds inside the safety margin', function (): void {
    // --- Arrange ---
    CarbonImmutable::setTestNow('2026-08-06 12:00:00 UTC');
    $store = app(OutboxLeaseStore::class);
    $ttl = $store->ttlSeconds();
    $lease = $store->acquire();
    expect($lease)->toBeInstanceOf(OutboxLease::class);

    $renewedAt = CarbonImmutable::parse('2026-08-06 12:00:25 UTC');
    $advanced = false;
    DB::beforeExecuting(function (string $query) use (&$advanced, $renewedAt, $ttl): void {
        if ($advanced || ! str_contains($query, OutboxLeaseStore::TABLE)) {
            return;
        }

        $advanced = true;
        CarbonImmutable::setTestNow($renewedAt->addSeconds($ttl - 15));
    });

    // --- Act ---
    CarbonImmutable::setTestNow($renewedAt);
    $continued = $lease->renewIfDue();

    // --- Assert ---
    expect($advanced)->toBeTrue();
    expect($continued)->toBeFalse();
});

test('reports remaining lease time with sub-second precision and zero once expired or released', function (): void {
    // --- Arrange ---
    CarbonImmutable::setTestNow('2026-08-06 12:00:00.000000 UTC');
    $store = app(OutboxLeaseStore::class);
    $ttl = $store->ttlSeconds();
    $lease = $store->acquire();
    expect($lease)->toBeInstanceOf(OutboxLease::class);

    // --- Act ---
    CarbonImmutable::setTestNow(
        CarbonImmutable::parse('2026-08-06 12:00:00.000000 UTC')->addSeconds($ttl - 4)->addMicroseconds(250_000),
    );
    $remainingMidWindow = $lease->remainingSeconds();

    CarbonImmutable::setTestNow(
        CarbonImmutable::parse('2026-08-06 12:00:00.000000 UTC')->addSeconds($ttl + 5),
    );
    $remainingAfterExpiry = $lease->remainingSeconds();

    CarbonImmutable::setTestNow('2026-08-06 12:00:30.000000 UTC');
    $lease->release();
    $remainingAfterRelease = $lease->remainingSeconds();

    // --- Assert ---
    expect($remainingMidWindow)->toBe(3.75);
    expect($remainingAfterExpiry)->toBe(0.0);
    expect($remainingAfterRelease)->toBe(0.0);
});

test('derives lease ttl from the longest configured broker publish timeout', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections', [
        'rabbitmq' => [
            'driver' => 'rabbitmq',
            'connection_timeout' => 5,
            'publisher_confirm_timeout' => 150,
        ],
        'snssqs' => [
            'driver' => 'snssqs',
            'connection_timeout' => 3,
            'request_timeout' => 60,
        ],
        'pubsub' => [
            'driver' => 'pubsub',
            'connection_timeout' => 3,
        ],
    ]);

    // --- Act ---
    $rabbitMqTtl = (new OutboxLeaseStore(app('config')))->ttlSeconds();

    config()->set('spoolrail.connections.snssqs.request_timeout', 200);
    $awsTtl = (new OutboxLeaseStore(app('config')))->ttlSeconds();

    config()->set('spoolrail.connections', [
        'array' => ['driver' => 'array'],
    ]);
    $defaultTtl = (new OutboxLeaseStore(app('config')))->ttlSeconds();

    // --- Assert ---
    expect($rabbitMqTtl)->toBe(215);
    expect($awsTtl)->toBe(263);
    expect($defaultTtl)->toBe(120);
});
