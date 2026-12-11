<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Subscriptions;

use BadMethodCallException;
use Illuminate\Cache\ArrayLock;
use Illuminate\Cache\ArrayStore;
use Illuminate\Cache\DatabaseLock;
use Illuminate\Cache\DatabaseStore;
use Illuminate\Cache\Lock;
use Illuminate\Cache\MemcachedLock;
use Illuminate\Cache\NoLock;
use Illuminate\Cache\NullStore;
use Illuminate\Cache\PhpRedisLock;
use Illuminate\Cache\RedisLock;
use Illuminate\Cache\RedisStore;
use Illuminate\Contracts\Cache\Factory as CacheFactory;
use Illuminate\Contracts\Cache\LockProvider;
use Illuminate\Contracts\Config\Repository as Config;
use Illuminate\Database\Connection;
use Illuminate\Support\Carbon;
use Memcached;
use ReflectionMethod;
use ReflectionProperty;
use RuntimeException;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Throwable;

/** @internal */
class HandoffLockStore
{
    private const string COMPLETION_OWNER = 'spoolrail:completed';

    /** @var array<string, ReflectionProperty> */
    private static array $reflectionProperties = [];

    public function __construct(
        private CacheFactory $cacheStores,
        private Config $config,
    ) {}

    public function ensureConfigured(int $expiry): void
    {
        $this->newLock($this->lockProvider(), 'spoolrail:handoff:configuration', $expiry);
    }

    public function acquire(
        string $handoffKey,
        int $attemptSeconds,
        int $expiry,
        string $subscription,
        string $messageId,
    ): HandoffLock|HandoffOutcome {
        $lockProvider = $this->lockProvider();

        if ($lockProvider instanceof RedisStore) {
            $lock = $this->newLock($lockProvider, $handoffKey, $attemptSeconds);

            if ($lock::class === RedisLock::class || $lock::class === PhpRedisLock::class) {
                $claim = $this->claimSingleKey($lock);

                return $claim instanceof HandoffOutcome
                    ? $claim
                    : new HandoffLock(
                        $lock,
                        fn (): bool => $this->promoteRedis($lockProvider, $handoffKey, $expiry),
                        promotesInPlace: true,
                    );
            }
        }

        if ($lockProvider instanceof DatabaseStore) {
            $lock = $this->newLock($lockProvider, $handoffKey, $attemptSeconds);

            if ($lock::class === DatabaseLock::class) {
                $claim = $this->claimSingleKey($lock);

                return $claim instanceof HandoffOutcome
                    ? $claim
                    : new HandoffLock(
                        $lock,
                        fn (): bool => $this->promoteDatabase($lockProvider, $handoffKey, $expiry),
                        promotesInPlace: true,
                    );
            }
        }

        return $this->acquireDualKey(
            $lockProvider,
            $handoffKey,
            $attemptSeconds,
            $expiry,
            $subscription,
            $messageId,
        );
    }

    private function promoteRedis(RedisStore $store, string $handoffKey, int $expiry): bool
    {
        return (bool) $store->lockConnection()->command('setex', [
            $store->getPrefix().$handoffKey,
            $expiry,
            self::COMPLETION_OWNER,
        ]);
    }

    private function promoteDatabase(DatabaseStore $store, string $handoffKey, int $expiry): bool
    {
        $table = $this->property($store, DatabaseStore::class, 'lockTable');

        if (! is_string($table)) {
            return false;
        }

        $connection = $store->getLockConnection() ?? $store->getConnection();
        $updated = $connection->table($table)
            ->where('key', $store->getPrefix().$handoffKey)
            ->update([
                'owner' => self::COMPLETION_OWNER,
                'expiration' => Carbon::now()->getTimestamp() + $expiry,
            ]);

        if ($updated >= 1) {
            return true;
        }

        return $this->retainCompletion($store, $handoffKey, $expiry);
    }

    private function retainCompletion(LockProvider $lockProvider, string $key, int $expiry): bool
    {
        $completionLock = $this->newLock($lockProvider, $key, $expiry, self::COMPLETION_OWNER);

        return $completionLock->get() || $this->isCompleted($completionLock);
    }

    /**
     * @param  class-string  $class
     */
    private function property(object $object, string $class, string $property): mixed
    {
        $key = "$class::$property";

        return (self::$reflectionProperties[$key] ??= new ReflectionProperty($class, $property))
            ->getValue($object);
    }

    private function claimSingleKey(Lock $lock): ?HandoffOutcome
    {
        if ($lock->get()) {
            return null;
        }

        return $this->isCompleted($lock)
            ? HandoffOutcome::AlreadyCompleted
            : HandoffOutcome::InProgress;
    }

    private function acquireDualKey(
        LockProvider $lockProvider,
        string $handoffKey,
        int $attemptSeconds,
        int $expiry,
        string $subscription,
        string $messageId,
    ): HandoffLock|HandoffOutcome {
        $completionKey = "$handoffKey:completed";
        $attemptLock = $this->newLock($lockProvider, "$handoffKey:attempt", $attemptSeconds);

        if (! $attemptLock->get()) {
            return $this->isCompleted($this->newLock($lockProvider, $completionKey, $expiry))
                ? HandoffOutcome::AlreadyCompleted
                : HandoffOutcome::InProgress;
        }

        try {
            $owner = $this->activeOwner($this->newLock($lockProvider, $completionKey, $expiry));
        } catch (Throwable $exception) {
            $this->releaseQuietly($attemptLock);

            throw $exception;
        }

        if ($owner === self::COMPLETION_OWNER) {
            $this->releaseQuietly($attemptLock);

            return HandoffOutcome::AlreadyCompleted;
        }

        if ($owner !== null) {
            $this->releaseQuietly($attemptLock);

            throw ConsumerException::unexpectedCompletionLockOwner($subscription, $messageId);
        }

        return new HandoffLock(
            $attemptLock,
            fn (): bool => $this->retainCompletion($lockProvider, $completionKey, $expiry),
            promotesInPlace: false,
        );
    }

    private function isCompleted(Lock $lock): bool
    {
        return $this->activeOwner($lock) === self::COMPLETION_OWNER;
    }

    private function activeOwner(Lock $lock): mixed
    {
        if ($lock instanceof ArrayLock) {
            return $this->activeArrayOwner($lock);
        }

        if ($lock::class === DatabaseLock::class) {
            return $this->activeDatabaseOwner($lock);
        }

        if ($lock instanceof MemcachedLock) {
            return $this->activeMemcachedOwner($lock);
        }

        return new ReflectionMethod($lock, 'getCurrentOwner')->invoke($lock);
    }

    private function activeArrayOwner(ArrayLock $lock): ?string
    {
        $store = $this->property($lock, ArrayLock::class, 'store');
        $name = $this->property($lock, Lock::class, 'name');

        if (! $store instanceof ArrayStore || ! is_string($name)) {
            return null;
        }

        $entry = $store->locks[$name] ?? null;

        if ($entry === null) {
            return null;
        }

        // ArrayLock::getCurrentOwner() does not check expiration.
        if ($entry['expiresAt'] !== null && ! $entry['expiresAt']->isFuture()) {
            return null;
        }

        return $entry['owner'];
    }

    private function activeDatabaseOwner(DatabaseLock $lock): ?string
    {
        // Query via write PDO with expiration filtering across Laravel 12 and 13.
        $connection = $this->property($lock, DatabaseLock::class, 'connection');
        $table = $this->property($lock, DatabaseLock::class, 'table');
        $name = $this->property($lock, Lock::class, 'name');

        if (! $connection instanceof Connection || ! is_string($table) || ! is_string($name)) {
            return null;
        }

        $owner = $connection->table($table)
            ->useWritePdo()
            ->where('key', $name)
            ->where('expiration', '>', Carbon::now()->getTimestamp())
            ->value('owner');

        return is_string($owner) ? $owner : null;
    }

    private function activeMemcachedOwner(MemcachedLock $lock): mixed
    {
        // MemcachedLock::getCurrentOwner() returns false on a missing key in Laravel 12 and early 13,
        // and collapses read errors into null.
        $memcached = $this->property($lock, MemcachedLock::class, 'memcached');
        $name = $this->property($lock, Lock::class, 'name');

        if (! is_object($memcached) || ! is_string($name)) {
            return null;
        }

        /** @var Memcached $memcached */
        $owner = $memcached->get($name);
        $resultCode = $memcached->getResultCode();

        // libmemcached result codes: 0 = RES_SUCCESS, 16 = RES_NOTFOUND.
        return match ($resultCode) {
            0 => $owner,
            16 => null,
            default => throw new RuntimeException("Failed to inspect Memcached handoff completion lock [$name] (result code $resultCode)."),
        };
    }

    private function newLock(
        LockProvider $lockProvider,
        string $name,
        int $seconds,
        ?string $owner = null,
    ): Lock {
        try {
            $lock = $lockProvider->lock($name, $seconds, $owner);
        } catch (BadMethodCallException) {
            throw ConfigurationException::unsupportedHandoffIdempotencyCacheStore($this->cacheStoreName());
        }

        if (! $lock instanceof Lock || $lock instanceof NoLock) {
            throw ConfigurationException::unsupportedHandoffIdempotencyCacheStore($this->cacheStoreName());
        }

        return $lock;
    }

    private function lockProvider(): LockProvider
    {
        $store = $this->cacheStores->store($this->cacheStoreName())->getStore();

        if ($store instanceof NullStore || ! $store instanceof LockProvider) {
            throw ConfigurationException::unsupportedHandoffIdempotencyCacheStore($this->cacheStoreName());
        }

        return $store;
    }

    private function cacheStoreName(): ?string
    {
        /** @var string|null $store */
        $store = $this->config->get('spoolrail.handoff_idempotency.cache_store');

        return $store;
    }

    private function releaseQuietly(Lock $lock): void
    {
        try {
            $lock->release();
        } catch (Throwable) {
            // Cleanup failures must not suppress a completed check or mask an unwinding exception.
        }
    }
}
