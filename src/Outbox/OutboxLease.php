<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Outbox;

use Carbon\CarbonImmutable;
use Illuminate\Database\ConnectionInterface;
use Throwable;

class OutboxLease
{
    private const int RENEW_INTERVAL_SECONDS = 20;

    private const int RENEW_SAFETY_MARGIN_SECONDS = 15;

    private const int RENEW_RETRY_DELAY_SECONDS = 5;

    private int $nextRenewAt;

    private bool $released = false;

    public function __construct(
        private readonly ConnectionInterface $connection,
        private readonly string $table,
        private readonly string $owner,
        private readonly int $ttlSeconds,
        int $acquiredAt,
        private int $expiresAt,
    ) {
        $this->nextRenewAt = $acquiredAt + self::RENEW_INTERVAL_SECONDS;
    }

    public function renewIfDue(): bool
    {
        if ($this->released) {
            return false;
        }

        $now = CarbonImmutable::now()->getTimestamp();

        if ($now >= $this->expiresAt) {
            return false;
        }

        if ($now < $this->nextRenewAt) {
            return true;
        }

        return $this->renew($now);
    }

    public function remainingSeconds(): float
    {
        if ($this->released) {
            return 0.0;
        }

        $now = CarbonImmutable::now();

        return max(0.0, ($this->expiresAt - $now->getTimestamp()) - ($now->micro / 1_000_000));
    }

    public function release(): void
    {
        if ($this->released) {
            return;
        }

        $this->released = true;

        try {
            $this->connection->table($this->table)
                ->useWritePdo()
                ->where('name', OutboxLeaseStore::LOCK_NAME)
                ->where('owner', $this->owner)
                ->update([
                    'owner' => null,
                    'expires_at' => 0,
                ]);
        } catch (Throwable) {
            // Cleanup failures must not mask the outbox dispatch result.
        }
    }

    private function renew(int $now): bool
    {
        $newExpiresAt = $now + $this->ttlSeconds;

        try {
            $updated = $this->connection->table($this->table)
                ->useWritePdo()
                ->where('name', OutboxLeaseStore::LOCK_NAME)
                ->where('owner', $this->owner)
                ->where('expires_at', '>', $now)
                ->update([
                    'expires_at' => $newExpiresAt,
                ]);
        } catch (Throwable) {
            $failedAt = CarbonImmutable::now()->getTimestamp();
            $safetyDeadline = $this->expiresAt - self::RENEW_SAFETY_MARGIN_SECONDS;
            $this->nextRenewAt = min($failedAt + self::RENEW_RETRY_DELAY_SECONDS, $safetyDeadline);

            return $failedAt < $safetyDeadline;
        }

        if ($updated === 0) {
            $this->expiresAt = 0;

            return false;
        }

        $this->expiresAt = $newExpiresAt;
        $this->nextRenewAt = $now + self::RENEW_INTERVAL_SECONDS;

        return CarbonImmutable::now()->getTimestamp() < ($newExpiresAt - self::RENEW_SAFETY_MARGIN_SECONDS);
    }
}
