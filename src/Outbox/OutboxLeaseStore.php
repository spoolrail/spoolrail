<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Outbox;

use Carbon\CarbonImmutable;
use Illuminate\Contracts\Config\Repository;
use Illuminate\Database\ConnectionInterface;
use Illuminate\Database\QueryException;
use Illuminate\Database\SqlServerConnection;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Support\ConfigValue;

class OutboxLeaseStore
{
    public const string LOCK_NAME = 'publish';

    private const int TTL_MARGIN_SECONDS = 60;

    private const int DEFAULT_CONNECTION_TIMEOUT_SECONDS = 3;

    private const int DEFAULT_PUBLISH_TIMEOUT_SECONDS = 60;

    public function __construct(
        private Repository $config,
    ) {}

    public function acquire(): ?OutboxLease
    {
        $table = $this->lockTable();
        $connection = OutboxPublication::query()->getConnection();
        $now = CarbonImmutable::now()->getTimestamp();
        $ttlSeconds = $this->ttlSeconds();
        $owner = bin2hex(random_bytes(16));
        $expiresAt = $now + $ttlSeconds;

        if (! $this->claimLockRow($connection, $table, $owner, $now, $expiresAt)) {
            return null;
        }

        return new OutboxLease($connection, $table, $owner, $ttlSeconds, $now, $expiresAt);
    }

    public function ttlSeconds(): int
    {
        $maxSingleAttempt = self::DEFAULT_PUBLISH_TIMEOUT_SECONDS;
        $connections = $this->config->get('spoolrail.connections');

        if (is_array($connections)) {
            foreach ($connections as $connectionConfig) {
                if (! is_array($connectionConfig)) {
                    continue;
                }

                $maxSingleAttempt = max($maxSingleAttempt, $this->singleAttemptTimeout($connectionConfig));
            }
        }

        return $maxSingleAttempt + self::TTL_MARGIN_SECONDS;
    }

    private function claimLockRow(
        ConnectionInterface $connection,
        string $table,
        string $owner,
        int $now,
        int $expiresAt,
    ): bool {
        $claimed = $connection->table($table)
            ->useWritePdo()
            ->where('name', self::LOCK_NAME)
            ->where('expires_at', '<=', $now)
            ->update([
                'owner' => $owner,
                'expires_at' => $expiresAt,
            ]) > 0;

        if ($claimed) {
            return true;
        }

        $exists = $connection->table($table)
            ->useWritePdo()
            ->where('name', self::LOCK_NAME)
            ->exists();

        if ($exists) {
            return false;
        }

        return $this->insertInitialLockRow($connection, $table, $owner, $expiresAt);
    }

    private function insertInitialLockRow(
        ConnectionInterface $connection,
        string $table,
        string $owner,
        int $expiresAt,
    ): bool {
        $record = [
            'name' => self::LOCK_NAME,
            'owner' => $owner,
            'expires_at' => $expiresAt,
        ];

        if (! $connection instanceof SqlServerConnection) {
            return $connection->table($table)
                ->useWritePdo()
                ->insertOrIgnore($record) > 0;
        }

        try {
            return $connection->table($table)
                ->useWritePdo()
                ->insert($record);
        } catch (QueryException) {
            return false;
        }
    }

    private function lockTable(): string
    {
        $table = $this->config->get('spoolrail.outbox.table_names.locks');

        if (! is_string($table) || trim($table) === '') {
            throw ConfigurationException::invalidOutboxTableName('locks');
        }

        return $table;
    }

    /**
     * @param  array<array-key, mixed>  $connectionConfig
     */
    private function singleAttemptTimeout(array $connectionConfig): int
    {
        $driver = $connectionConfig['driver'] ?? null;

        if (! in_array($driver, ['rabbitmq', 'snssqs', 'pubsub'], true)) {
            return self::DEFAULT_PUBLISH_TIMEOUT_SECONDS;
        }

        $connectionTimeout = $this->positiveInt(
            $connectionConfig,
            'connection_timeout',
            self::DEFAULT_CONNECTION_TIMEOUT_SECONDS,
        );

        $publishTimeout = match ($driver) {
            'rabbitmq' => $this->positiveInt($connectionConfig, 'publisher_confirm_timeout', self::DEFAULT_PUBLISH_TIMEOUT_SECONDS),
            'snssqs' => $this->positiveInt($connectionConfig, 'request_timeout', self::DEFAULT_PUBLISH_TIMEOUT_SECONDS),
            'pubsub' => self::DEFAULT_PUBLISH_TIMEOUT_SECONDS,
        };

        return $connectionTimeout + $publishTimeout;
    }

    /**
     * @param  array<array-key, mixed>  $connectionConfig
     */
    private function positiveInt(array $connectionConfig, string $key, int $default): int
    {
        $value = ConfigValue::parseInt($connectionConfig[$key] ?? $default);

        return $value !== null && $value > 0 ? $value : $default;
    }
}
