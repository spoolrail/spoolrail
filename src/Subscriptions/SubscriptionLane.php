<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Subscriptions;

use Illuminate\Contracts\Queue\Queue;
use Illuminate\Queue\SyncQueue;
use Spoolrail\Spoolrail\Delivery;

/**
 * @phpstan-type DiscardContext array{
 *     transport_message_id: ?string,
 *     body_fingerprint: string,
 *     reason: string,
 * }
 */
class SubscriptionLane
{
    /** @var list<Delivery<mixed>> */
    private array $buffer = [];

    /** @var list<array{receipt: mixed, discard: ?DiscardContext}> */
    private array $pendingAcknowledgments = [];

    private ?float $oldestPendingAcknowledgmentAt = null;

    private bool $acknowledging = false;

    private ?float $acknowledgingSince = null;

    private bool $failureRecordedBeforeFlush = false;

    /** @var list<mixed> */
    private array $releases = [];

    /** @var Delivery<mixed>|null */
    private ?Delivery $active = null;

    private bool $receiving = false;

    private bool $releasing = false;

    private bool $lastReceiveWasEmpty = false;

    private RecoveryBackoff $recovery;

    public function __construct(
        public readonly Subscription $subscription,
        public readonly Queue $queue,
    ) {
        $this->recovery = new RecoveryBackoff;
    }

    public function mayReceive(float $now): bool
    {
        return ! $this->receiving
            && ! $this->hasWorkToDrain()
            && $this->recovery->mayRetry($now);
    }

    public function receiveStarted(): void
    {
        $this->receiving = true;
        $this->lastReceiveWasEmpty = false;
    }

    /** @param  list<Delivery<mixed>>  $deliveries */
    public function received(array $deliveries, float $now): bool
    {
        $this->receiving = false;
        $this->lastReceiveWasEmpty = $deliveries === [];
        $this->recovery->recordStart($now);
        array_push($this->buffer, ...$deliveries);

        return $this->recovery->resetWhenStable($now);
    }

    public function receiveFailed(float $now): void
    {
        $this->receiving = false;
        $this->fail($now);
    }

    public function hasReadyDelivery(): bool
    {
        return ! $this->active instanceof Delivery
            && ! $this->acknowledging
            && $this->buffer !== [];
    }

    /** @return Delivery<mixed> */
    public function activateNextDelivery(): Delivery
    {
        /** @var Delivery<mixed> $delivery */
        $delivery = array_shift($this->buffer);

        return $this->active = $delivery;
    }

    public function acknowledgmentStarted(): void
    {
        $this->active = null;
        $this->acknowledging = true;
    }

    public function acknowledged(): void
    {
        $this->active = null;
        $this->acknowledging = false;
    }

    /**
     * @param  ?DiscardContext  $discard
     */
    public function queueAcknowledgment(
        mixed $receipt,
        ?array $discard,
        float $now,
    ): void {
        $this->active = null;
        $this->pendingAcknowledgments[] = [
            'receipt' => $receipt,
            'discard' => $discard,
        ];
        $this->oldestPendingAcknowledgmentAt ??= $now;
    }

    public function shouldFlushAcknowledgments(
        int $batchSize,
        float $now,
        float $maxAgeSeconds,
    ): bool {
        if ($this->acknowledging || $this->pendingAcknowledgments === []) {
            return false;
        }

        if ($this->queue instanceof SyncQueue || $this->buffer === [] || $this->releases !== []) {
            return true;
        }

        if (count($this->pendingAcknowledgments) >= $batchSize) {
            return true;
        }

        return $this->oldestPendingAcknowledgmentAt !== null
            && $now - $this->oldestPendingAcknowledgmentAt >= $maxAgeSeconds;
    }

    /**
     * @return non-empty-list<array{receipt: mixed, discard: ?DiscardContext}>
     */
    public function beginAcknowledgmentFlush(): array
    {
        $this->acknowledging = true;
        $this->acknowledgingSince = $this->oldestPendingAcknowledgmentAt;

        /** @var non-empty-list<array{receipt: mixed, discard: ?DiscardContext}> $entries */
        $entries = $this->pendingAcknowledgments;
        $this->pendingAcknowledgments = [];
        $this->oldestPendingAcknowledgmentAt = null;

        return $entries;
    }

    public function batchAcknowledged(): void
    {
        $this->acknowledging = false;
        $this->acknowledgingSince = null;
        $this->failureRecordedBeforeFlush = false;
    }

    public function batchAcknowledgmentFailed(float $now): void
    {
        $this->acknowledging = false;
        $this->acknowledgingSince = null;

        if ($this->failureRecordedBeforeFlush) {
            $this->failureRecordedBeforeFlush = false;

            return;
        }

        $this->fail($now);
    }

    public function isAcknowledgmentInFlightOverdue(float $now, float $maxAgeSeconds): bool
    {
        return $this->acknowledging
            && $this->acknowledgingSince !== null
            && $now - $this->acknowledgingSince >= $maxAgeSeconds;
    }

    public function failedBeforeAcknowledgment(float $now): void
    {
        if ($this->active instanceof Delivery) {
            $this->releases[] = $this->active->receipt;
        }

        if ($this->pendingAcknowledgments !== []) {
            $this->failureRecordedBeforeFlush = true;
        }

        $this->fail($now);
    }

    public function acknowledgmentFailed(float $now): void
    {
        $this->acknowledging = false;
        $this->fail($now);
    }

    /** @param  list<Delivery<mixed>>  $deliveries */
    public function receivedAfterShutdown(array $deliveries): void
    {
        $this->receiving = false;
        $this->queueReleases($deliveries);
    }

    public function hasDeliveryToRelease(): bool
    {
        return ! $this->releasing
            && ! $this->acknowledging
            && $this->pendingAcknowledgments === []
            && $this->releases !== [];
    }

    public function beginRelease(): mixed
    {
        $this->releasing = true;

        return array_shift($this->releases);
    }

    /** @return non-empty-list<mixed> */
    public function beginBatchRelease(): array
    {
        $this->releasing = true;

        /** @var non-empty-list<mixed> $releases */
        $releases = $this->releases;
        $this->releases = [];

        return $releases;
    }

    public function finishRelease(): void
    {
        $this->releasing = false;
    }

    public function isIdle(): bool
    {
        return $this->lastReceiveWasEmpty && ! $this->hasWorkToDrain();
    }

    public function hasWorkToDrain(): bool
    {
        return $this->active instanceof Delivery
            || $this->buffer !== []
            || $this->pendingAcknowledgments !== []
            || $this->acknowledging
            || $this->releases !== []
            || $this->releasing;
    }

    private function fail(float $now): void
    {
        $this->recovery->recordFailure($now);
        $this->lastReceiveWasEmpty = false;
        $this->active = null;
        $this->queueReleases($this->buffer);
        $this->buffer = [];
    }

    /** @param  list<Delivery<mixed>>  $deliveries */
    private function queueReleases(array $deliveries): void
    {
        foreach ($deliveries as $delivery) {
            $this->releases[] = $delivery->receipt;
        }
    }
}
