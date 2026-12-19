<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Subscriptions;

use Exception;
use Illuminate\Contracts\Queue\Factory as QueueFactory;
use Illuminate\Contracts\Queue\Queue;
use Illuminate\Queue\DatabaseQueue;
use Illuminate\Support\Facades\Log;
use JsonException;
use PDO;
use Spoolrail\Spoolrail\Contracts\CanBatchSettlement;
use Spoolrail\Spoolrail\Contracts\CanClose;
use Spoolrail\Spoolrail\Contracts\CanManageTopology;
use Spoolrail\Spoolrail\Contracts\CanWaitForConsumerIo;
use Spoolrail\Spoolrail\Contracts\Driver;
use Spoolrail\Spoolrail\Delivery;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Spoolrail\Spoolrail\Exceptions\InvalidMessageException;
use Spoolrail\Spoolrail\Exceptions\SpoolrailException;
use Spoolrail\Spoolrail\Message;
use Spoolrail\Spoolrail\MessageEnvelope;
use Spoolrail\Spoolrail\SpoolrailManager;
use Spoolrail\Spoolrail\Support\ThrottledReporter;
use Spoolrail\Spoolrail\Topology\OwnershipPrefix;
use Spoolrail\Spoolrail\TransportContext;
use Throwable;

/**
 * @phpstan-import-type DiscardContext from SubscriptionLane
 */
class SubscriptionConsumer
{
    private const float MAX_PENDING_ACKNOWLEDGMENT_AGE_SECONDS = 1.0;

    private bool $stopping = false;

    private int $nextLaneIndex = 0;

    public function __construct(
        private SpoolrailManager $manager,
        private SubscriptionRegistry $subscriptions,
        private MessageEnvelope $envelope,
        private QueueFactory $queues,
        private QueueHandoff $queueHandoff,
        private ConsumerConfig $config,
        private OwnershipPrefix $ownershipPrefix,
        private ThrottledReporter $reporter,
    ) {}

    /**
     * @param  non-empty-list<string>  $subscriptionNames
     */
    public function consume(array $subscriptionNames, bool $stopWhenIdle = false): void
    {
        $idleWaitMilliseconds = $this->config->idleWaitMilliseconds();
        [$driver, $connectionName, $driverName, $lanes] = $this->resolve($subscriptionNames);
        $closed = false;

        try {
            for (; ;) {
                $now = $this->now();
                $this->startReceives($driver, $lanes, $now);
                $handoffAttempted = $this->handoffOne(
                    $driver,
                    $driverName,
                    $connectionName,
                    $lanes,
                    $now,
                );
                $afterHandoff = $handoffAttempted ? $this->now() : $now;
                $acknowledgmentsFlushed = $this->flushAcknowledgments($driver, $lanes, $afterHandoff);
                $releasesStarted = $this->startReleases($driver, $lanes);

                if ($this->shouldStop($lanes, $stopWhenIdle)) {
                    $closed = true;
                    $this->closeDriver($driver);

                    return;
                }
                if ($this->hasOverdueAcknowledgmentInFlight($lanes, $afterHandoff)) {
                    $this->waitForProgress($driver, $idleWaitMilliseconds);

                    continue;
                }
                if ($handoffAttempted || $acknowledgmentsFlushed || $releasesStarted) {
                    continue;
                }

                $this->waitForProgress($driver, $idleWaitMilliseconds);
            }
        } catch (SpoolrailException $exception) {
            throw $exception;
        } catch (Exception $exception) {
            throw ConsumerException::consumerStopped($exception);
        } finally {
            if (! $closed) {
                try {
                    $this->closeDriver($driver);
                } catch (Throwable) {
                    // Preserve the failure that terminated consumption.
                }
            }
        }
    }

    public function stop(): void
    {
        $this->stopping = true;
    }

    /**
     * @param  non-empty-list<string>  $subscriptionNames
     */
    public function ensureCanConsume(array $subscriptionNames): void
    {
        $this->resolve($subscriptionNames);
    }

    /**
     * @param  non-empty-list<string>  $subscriptionNames
     * @return array{Driver<mixed>, string, string, non-empty-list<SubscriptionLane>}
     */
    private function resolve(array $subscriptionNames): array
    {
        $this->config->exceptionCooldown();
        $defaultConnection = $this->manager->defaultConnectionName();
        $connectionName = null;
        $lanes = [];

        foreach ($subscriptionNames as $subscriptionName) {
            $subscription = $this->subscriptions->findOrFail($subscriptionName);
            $laneConnection = $subscription->connectionName($defaultConnection);
            $connectionName ??= $laneConnection;

            if ($laneConnection !== $connectionName) {
                throw ConfigurationException::mixedConsumerConnections();
            }

            $queue = $this->queues->connection($subscription->queueConnectionName());
            $this->rejectTransactionalDatabaseQueue($queue);
            $lanes[] = new SubscriptionLane($subscription, $queue);
        }

        $this->queueHandoff->ensureConfigured();
        $this->manager->ensureHandoffIdempotencyExpiry(
            $connectionName,
            $this->queueHandoff->expiry(),
        );

        /** @var Driver<mixed> $driver */
        $driver = $this->manager->connection($connectionName)->consumerDriver();

        if ($driver instanceof CanManageTopology) {
            $this->ownershipPrefix->current();
        }

        return [
            $driver,
            $connectionName,
            $this->manager->driverName($connectionName),
            $lanes,
        ];
    }

    /**
     * @param  Driver<mixed>  $driver
     * @param  list<SubscriptionLane>  $lanes
     */
    private function startReceives(Driver $driver, array $lanes, float $now): void
    {
        if ($this->stopping) {
            return;
        }

        foreach ($lanes as $lane) {
            if (! $lane->mayReceive($now)) {
                continue;
            }

            $lane->receiveStarted();
            $driver->receive(
                $lane->subscription->name(),
                function (array $deliveries) use ($lane): void {
                    $this->receiveCompleted($lane, $deliveries);
                },
                function (Throwable $exception) use ($lane): void {
                    $this->receiveFailed($lane, $exception);
                },
            );
        }
    }

    /**
     * @param  list<Delivery<mixed>>  $deliveries
     */
    private function receiveCompleted(
        SubscriptionLane $lane,
        array $deliveries,
    ): void {
        if ($this->stopping) {
            $lane->receivedAfterShutdown($deliveries);

            return;
        }

        if ($lane->received($deliveries, $this->now())) {
            $this->logRecovery($lane->subscription->name());
        }
    }

    private function receiveFailed(
        SubscriptionLane $lane,
        Throwable $exception,
    ): void {
        if ($this->stopping) {
            $lane->receivedAfterShutdown([]);

            return;
        }

        $lane->receiveFailed($this->now());
        $this->report($lane, $exception);
    }

    /**
     * @param  Driver<mixed>  $driver
     * @param  list<SubscriptionLane>  $lanes
     */
    private function handoffOne(
        Driver $driver,
        string $driverName,
        string $connectionName,
        array $lanes,
        float $now,
    ): bool {
        $lane = $this->nextReadyLane($lanes);

        if (! $lane instanceof SubscriptionLane) {
            return false;
        }

        $delivery = $lane->activateNextDelivery();

        try {
            $result = $this->handoff($delivery, $driverName, $connectionName, $lane);
        } catch (Throwable $exception) {
            $lane->failedBeforeAcknowledgment($this->now());
            $this->report($lane, $exception);

            return true;
        }

        if ($result === HandoffOutcome::InProgress) {
            $lane->failedBeforeAcknowledgment($this->now());
            $this->logHandoffInProgress($lane, $delivery);

            return true;
        }

        $receipt = $delivery->receipt;
        $discard = $result instanceof InvalidMessageException
            ? $this->discardContext($delivery, $result)
            : null;

        if ($driver instanceof CanBatchSettlement) {
            $lane->queueAcknowledgment($receipt, $discard, $now);

            return true;
        }

        $lane->acknowledgmentStarted();
        $driver->acknowledge(
            $receipt,
            function () use ($lane, $discard): void {
                $lane->acknowledged();

                if ($discard !== null) {
                    $this->reportDiscard($lane, $discard);
                }
            },
            function (Throwable $exception) use ($lane): void {
                $lane->acknowledgmentFailed($this->now());
                $this->report($lane, $exception);
            },
        );

        return true;
    }

    /**
     * @param  Driver<mixed>  $driver
     * @param  list<SubscriptionLane>  $lanes
     */
    private function flushAcknowledgments(Driver $driver, array $lanes, float $now): bool
    {
        if (! $driver instanceof CanBatchSettlement) {
            return false;
        }

        $batchSize = $driver->settlementBatchSize();
        $progressed = false;

        foreach ($lanes as $lane) {
            if (! $lane->shouldFlushAcknowledgments(
                $batchSize,
                $now,
                self::MAX_PENDING_ACKNOWLEDGMENT_AGE_SECONDS,
            )) {
                continue;
            }

            $progressed = true;
            $entries = $lane->beginAcknowledgmentFlush();
            /** @var non-empty-list<mixed> $receipts */
            $receipts = array_column($entries, 'receipt');

            $driver->acknowledgeBatch(
                $receipts,
                function (array $acknowledged, ?Throwable $failure) use ($lane, $entries): void {
                    if ($failure instanceof Throwable) {
                        $lane->batchAcknowledgmentFailed($this->now());
                        $this->reportBatchDiscards($lane, $entries, $acknowledged);
                        $this->report($lane, $failure);

                        return;
                    }

                    $lane->batchAcknowledged();
                    $this->reportBatchDiscards($lane, $entries, $acknowledged);
                },
            );
        }

        return $progressed;
    }

    /**
     * @param  list<array{receipt: mixed, discard: ?DiscardContext}>  $entries
     * @param  list<mixed>  $acknowledged
     */
    private function reportBatchDiscards(
        SubscriptionLane $lane,
        array $entries,
        array $acknowledged,
    ): void {
        if ($acknowledged === [] || ! array_any(
            $entries,
            static fn (array $entry): bool => $entry['discard'] !== null,
        )) {
            return;
        }

        $matched = [];

        foreach ($acknowledged as $settledReceipt) {
            foreach ($entries as $index => $entry) {
                if (! isset($matched[$index]) && $entry['receipt'] === $settledReceipt) {
                    $matched[$index] = true;

                    break;
                }
            }
        }

        foreach ($entries as $index => $entry) {
            if (isset($matched[$index]) && $entry['discard'] !== null) {
                $this->reportDiscard($lane, $entry['discard']);
            }
        }
    }

    /** @param  list<SubscriptionLane>  $lanes */
    private function hasOverdueAcknowledgmentInFlight(array $lanes, float $now): bool
    {
        return array_any(
            $lanes,
            static fn (SubscriptionLane $lane): bool => $lane->isAcknowledgmentInFlightOverdue(
                $now,
                self::MAX_PENDING_ACKNOWLEDGMENT_AGE_SECONDS,
            ),
        );
    }

    /** @param list<SubscriptionLane> $lanes */
    private function nextReadyLane(array $lanes): ?SubscriptionLane
    {
        $count = count($lanes);

        for ($offset = 0; $offset < $count; $offset++) {
            $index = ($this->nextLaneIndex + $offset) % $count;
            $lane = $lanes[$index];

            if ($lane->hasReadyDelivery()) {
                $this->nextLaneIndex = ($index + 1) % $count;

                return $lane;
            }
        }

        return null;
    }

    /**
     * @param  Driver<mixed>  $driver
     * @param  list<SubscriptionLane>  $lanes
     */
    private function startReleases(Driver $driver, array $lanes): bool
    {
        $progressed = false;

        foreach ($lanes as $lane) {
            if (! $lane->hasDeliveryToRelease()) {
                continue;
            }

            $progressed = true;
            $released = fn () => $lane->finishRelease();
            $fail = function (Throwable $exception) use ($lane): void {
                $lane->finishRelease();
                $this->report($lane, $exception);
            };

            if ($driver instanceof CanBatchSettlement) {
                $driver->releaseBatch($lane->beginBatchRelease(), $released, $fail);

                continue;
            }

            $driver->release($lane->beginRelease(), $released, $fail);
        }

        return $progressed;
    }

    /** @param  Delivery<mixed>  $delivery */
    private function handoff(
        Delivery $delivery,
        string $driverName,
        string $connectionName,
        SubscriptionLane $lane,
    ): InvalidMessageException|HandoffOutcome|null {
        $subscription = $lane->subscription;
        $transport = new TransportContext(
            driver: $driverName,
            connectionName: $connectionName,
            topic: $subscription->topic(),
            subscription: $subscription->name(),
            headers: $delivery->headers,
            transportMessageId: $delivery->transportMessageId,
            transportPublishedAt: $delivery->transportPublishedAt,
            redelivered: $delivery->redelivered,
            orderingKey: $delivery->orderingKey,
        );

        $decoded = $this->decodeDelivery($delivery->body, $transport);

        if (! $decoded instanceof Message) {
            return $decoded;
        }

        return $this->queueHandoff->push(
            $subscription,
            $decoded->withTransport($transport),
            $lane->queue,
        );
    }

    private function decodeDelivery(
        string $body,
        TransportContext $transport,
    ): Message|InvalidMessageException|null {
        try {
            return $this->envelope->decode($body);
        } catch (InvalidMessageException $exception) {
            return $this->handleInvalidDelivery($body, $transport, $exception);
        }
    }

    private function handleInvalidDelivery(
        string $body,
        TransportContext $transport,
        InvalidMessageException $exception,
    ): ?InvalidMessageException {
        $previous = $exception->getPrevious();

        if ($previous instanceof JsonException) {
            if (in_array($previous->getCode(), [
                JSON_ERROR_STATE_MISMATCH,
                JSON_ERROR_CTRL_CHAR,
                JSON_ERROR_SYNTAX,
                JSON_ERROR_UTF8,
                JSON_ERROR_UTF16,
            ], true)) {
                return $exception;
            }

            throw $exception;
        }

        $decoded = json_decode($body, true);

        if (! is_array($decoded)) {
            return $exception;
        }

        if (! $this->manager->shouldDiscardInvalidMessage($decoded, $transport)) {
            throw $exception;
        }

        return null;
    }

    /**
     * @param  Delivery<mixed>  $delivery
     * @return DiscardContext
     */
    private function discardContext(
        Delivery $delivery,
        InvalidMessageException $exception,
    ): array {
        return [
            'transport_message_id' => $delivery->transportMessageId,
            'body_fingerprint' => hash('sha256', $delivery->body),
            'reason' => $exception->getMessage(),
        ];
    }

    /**
     * @param  DiscardContext  $discard
     */
    private function reportDiscard(
        SubscriptionLane $lane,
        array $discard,
    ): void {
        $subscription = $lane->subscription->name();
        $key = "spoolrail:consumer:discard:$subscription:".hash('sha256', $discard['reason']);

        $this->reporter->run(
            $key,
            $this->config->exceptionCooldown(),
            static function () use ($subscription, $discard): void {
                Log::error('Spoolrail discarded an invalid message classified as non-retryable.', [
                    'subscription' => $subscription,
                    'transport_message_id' => $discard['transport_message_id'],
                    'body_fingerprint' => $discard['body_fingerprint'],
                    'reason' => $discard['reason'],
                ]);
            },
        );
    }

    /** @param Delivery<mixed> $delivery */
    private function logHandoffInProgress(SubscriptionLane $lane, Delivery $delivery): void
    {
        $subscription = $lane->subscription->name();

        $this->reporter->run(
            "spoolrail:consumer:handoff-in-progress:$subscription",
            $this->config->exceptionCooldown(),
            static function () use ($subscription, $delivery): void {
                Log::warning('Spoolrail deferred a message because its Queue handoff is already in progress.', [
                    'subscription' => $subscription,
                    'transport_message_id' => $delivery->transportMessageId,
                ]);
            },
        );
    }

    private function report(SubscriptionLane $lane, Throwable $exception): void
    {
        $subscription = $lane->subscription->name();
        $rootCauseClass = ThrottledReporter::rootCauseClass($exception);

        $this->reporter->reportException(
            "spoolrail:consumer:subscription:$subscription:$rootCauseClass",
            $this->config->exceptionCooldown(),
            ConsumerException::subscriptionFailed($subscription, $exception),
        );
    }

    private function logRecovery(string $subscription): void
    {
        try {
            Log::notice('Spoolrail subscription recovered.', ['subscription' => $subscription]);
        } catch (Throwable) {
            // Recovery reporting must not interrupt consumption.
        }
    }

    /** @param  list<SubscriptionLane>  $lanes */
    private function shouldStop(array $lanes, bool $stopWhenIdle): bool
    {
        if ($this->stopping) {
            return ! array_any(
                $lanes,
                static fn (SubscriptionLane $lane): bool => $lane->hasWorkToDrain(),
            );
        }

        return $stopWhenIdle && array_all(
            $lanes,
            static fn (SubscriptionLane $lane): bool => $lane->isIdle(),
        );
    }

    /** @param  Driver<mixed>  $driver */
    private function waitForProgress(Driver $driver, int $idleWaitMilliseconds): void
    {
        if ($driver instanceof CanWaitForConsumerIo) {
            $driver->waitForConsumerIo();

            return;
        }

        usleep($idleWaitMilliseconds * 1_000);
    }

    /** @param  Driver<mixed>  $driver */
    private function closeDriver(Driver $driver): void
    {
        if ($driver instanceof CanClose) {
            $driver->close();
        }
    }

    private function rejectTransactionalDatabaseQueue(Queue $queue): void
    {
        if (! $queue instanceof DatabaseQueue || ! $this->hasOpenTransaction($queue)) {
            return;
        }

        throw ConsumerException::openDatabaseTransaction();
    }

    private function hasOpenTransaction(DatabaseQueue $queue): bool
    {
        $database = $queue->getDatabase();
        $pdo = $database->getRawPdo();
        if ($database->transactionLevel() > 0) {
            return true;
        }

        return $pdo instanceof PDO && $pdo->inTransaction();
    }

    protected function now(): float
    {
        return microtime(true);
    }
}
