<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Subscriptions;

use BadMethodCallException;
use Illuminate\Cache\ArrayLock;
use Illuminate\Cache\ArrayStore;
use Illuminate\Cache\DatabaseLock;
use Illuminate\Cache\Lock;
use Illuminate\Cache\MemcachedLock;
use Illuminate\Cache\NoLock;
use Illuminate\Cache\NullStore;
use Illuminate\Contracts\Cache\Factory as CacheFactory;
use Illuminate\Contracts\Cache\LockProvider;
use Illuminate\Contracts\Cache\Repository as Cache;
use Illuminate\Contracts\Config\Repository as Config;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Contracts\Queue\Queue;
use Illuminate\Database\Connection;
use Illuminate\Support\Carbon;
use Memcached;
use ReflectionMethod;
use ReflectionProperty;
use RuntimeException;
use Spoolrail\Spoolrail\Events\MessageConsumed;
use Spoolrail\Spoolrail\Events\MessageConsuming;
use Spoolrail\Spoolrail\Events\MessageConsumptionFailed;
use Spoolrail\Spoolrail\Exceptions\InvalidConfigException;
use Spoolrail\Spoolrail\Exceptions\QueueHandoffException;
use Spoolrail\Spoolrail\Jobs\HandleMessageJob;
use Spoolrail\Spoolrail\Jobs\HandlerQueuePolicy;
use Spoolrail\Spoolrail\Message;
use Throwable;

class QueueHandoff
{
    private const string COMPLETION_LOCK_OWNER = 'spoolrail:completed';

    private const int MAX_ATTEMPT_LOCK_SECONDS = 60;

    public function __construct(
        private HandlerQueuePolicy $handlerQueuePolicy,
        private CacheFactory $cacheStores,
        private Config $config,
        private ExceptionHandler $exceptions,
    ) {}

    public function ensureConfigured(): void
    {
        $lockProvider = $this->lockProvider($this->cache());

        $this->newLock($lockProvider, 'spoolrail:handoff:configuration', $this->expiry());
    }

    public function push(Subscription $subscription, Message $message, Queue $queue): void
    {
        $lockProvider = $this->lockProvider($this->cache());
        $handoffKey = $this->handoffKey($subscription, $message);
        $completionKey = "$handoffKey:completed";
        $expiry = $this->expiry();
        $attemptLock = $this->newLock(
            $lockProvider,
            "$handoffKey:attempt",
            min($expiry, self::MAX_ATTEMPT_LOCK_SECONDS),
        );

        if (! $attemptLock->get()) {
            if ($this->isCompleted($this->newLock($lockProvider, $completionKey, $expiry))) {
                return;
            }

            throw QueueHandoffException::alreadyInProgress($subscription->name(), $message->id);
        }

        try {
            if ($this->wasRecentlyHandedOff($lockProvider, $completionKey, $expiry, $subscription, $message)) {
                return;
            }

            $this->dispatch(new MessageConsuming($message));

            try {
                $this->pushJob($subscription, $message, $queue);
            } catch (Throwable $exception) {
                $this->dispatch(new MessageConsumptionFailed($message, $exception));

                throw $exception;
            }

            $this->retainCompletionLock($lockProvider, $completionKey, $expiry, $subscription, $message);
            $this->dispatch(new MessageConsumed($message));
        } finally {
            $this->releaseAttemptLock($attemptLock);
        }
    }

    private function wasRecentlyHandedOff(
        LockProvider $lockProvider,
        string $completionKey,
        int $expiry,
        Subscription $subscription,
        Message $message,
    ): bool {
        $owner = $this->activeCompletionOwner($this->newLock($lockProvider, $completionKey, $expiry));

        if ($owner === null) {
            return false;
        }

        if ($owner === self::COMPLETION_LOCK_OWNER) {
            return true;
        }

        throw QueueHandoffException::alreadyInProgress($subscription->name(), $message->id);
    }

    private function isCompleted(Lock $completionLock): bool
    {
        return $this->activeCompletionOwner($completionLock) === self::COMPLETION_LOCK_OWNER;
    }

    private function activeCompletionOwner(Lock $completionLock): mixed
    {
        if ($completionLock instanceof ArrayLock) {
            return $this->activeArrayLockOwner($completionLock);
        }

        if ($completionLock::class === DatabaseLock::class) {
            return $this->activeDatabaseLockOwner($completionLock);
        }

        if ($completionLock instanceof MemcachedLock) {
            return $this->activeMemcachedLockOwner($completionLock);
        }

        return new ReflectionMethod($completionLock, 'getCurrentOwner')->invoke($completionLock);
    }

    private function activeArrayLockOwner(ArrayLock $lock): ?string
    {
        $store = new ReflectionProperty(ArrayLock::class, 'store')->getValue($lock);
        $name = new ReflectionProperty(Lock::class, 'name')->getValue($lock);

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

    private function activeDatabaseLockOwner(DatabaseLock $lock): ?string
    {
        // Query via write PDO with expiration filtering across Laravel 12 and 13.
        $connection = new ReflectionProperty(DatabaseLock::class, 'connection')->getValue($lock);
        $table = new ReflectionProperty(DatabaseLock::class, 'table')->getValue($lock);
        $name = new ReflectionProperty(Lock::class, 'name')->getValue($lock);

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

    private function activeMemcachedLockOwner(MemcachedLock $lock): mixed
    {
        // MemcachedLock::getCurrentOwner() returns false on a missing key in Laravel 12 and early 13,
        // and collapses read errors into null.
        $memcached = new ReflectionProperty(MemcachedLock::class, 'memcached')->getValue($lock);
        $name = new ReflectionProperty(Lock::class, 'name')->getValue($lock);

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

    private function retainCompletionLock(
        LockProvider $lockProvider,
        string $completionKey,
        int $expiry,
        Subscription $subscription,
        Message $message,
    ): void {
        try {
            $completionLock = $this->newLock($lockProvider, $completionKey, $expiry, self::COMPLETION_LOCK_OWNER);

            if ($completionLock->get() || $this->isCompleted($completionLock)) {
                return;
            }

            $this->report(QueueHandoffException::couldNotRetainCompletionLock($subscription->name(), $message->id));
        } catch (Throwable $exception) {
            $this->report(QueueHandoffException::couldNotRetainCompletionLock(
                $subscription->name(),
                $message->id,
                $exception,
            ));
        }
    }

    private function report(Throwable $exception): void
    {
        try {
            $this->exceptions->report($exception);
        } catch (Throwable) {
            // Bookkeeping failures must not prevent broker acknowledgment after queue handoff.
        }
    }

    private function releaseAttemptLock(Lock $attemptLock): void
    {
        try {
            $attemptLock->release();
        } catch (Throwable) {
            // Cleanup failures must not fail a completed handoff or mask an unwinding exception.
        }
    }

    private function pushJob(Subscription $subscription, Message $message, Queue $queue): void
    {
        $job = new HandleMessageJob($message);

        $this->handlerQueuePolicy->apply($subscription->handlerClass(), $job);

        $queue->push($job, '', $subscription->queueName());
    }

    private function dispatch(object $event): void
    {
        try {
            event($event);
        } catch (Throwable) {
            // Observers must not enter queue handoff control flow.
        }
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
            throw InvalidConfigException::unsupportedHandoffIdempotencyCacheStore($this->cacheStoreName());
        }

        if (! $lock instanceof Lock || $lock instanceof NoLock) {
            throw InvalidConfigException::unsupportedHandoffIdempotencyCacheStore($this->cacheStoreName());
        }

        return $lock;
    }

    private function cache(): Cache
    {
        return $this->cacheStores->store($this->cacheStoreName());
    }

    private function lockProvider(Cache $cache): LockProvider
    {
        $store = $cache->getStore();

        if ($store instanceof NullStore || ! $store instanceof LockProvider) {
            throw InvalidConfigException::unsupportedHandoffIdempotencyCacheStore($this->cacheStoreName());
        }

        return $store;
    }

    private function cacheStoreName(): ?string
    {
        /** @var string|null $store */
        $store = $this->config->get('spoolrail.handoff_idempotency.cache_store');

        return $store;
    }

    private function expiry(): int
    {
        $expiry = $this->config->get('spoolrail.handoff_idempotency.expiry', 600);

        if (! is_int($expiry) || $expiry < 1) {
            throw InvalidConfigException::invalidHandoffIdempotencyExpiry();
        }

        return $expiry;
    }

    private function handoffKey(Subscription $subscription, Message $message): string
    {
        return 'spoolrail:handoff:'.hash('xxh128', "{$subscription->name()}:$message->id");
    }
}
