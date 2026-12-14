<?php

declare(strict_types=1);

use Carbon\CarbonImmutable;
use Illuminate\Cache\ArrayStore;
use Illuminate\Contracts\Cache\Lock;
use Illuminate\Contracts\Cache\Repository;
use Illuminate\Contracts\Foundation\Application;
use Illuminate\Contracts\Queue\Factory as QueueFactory;
use Illuminate\Contracts\Queue\Queue;
use Illuminate\Log\Events\MessageLogged;
use Illuminate\Support\Facades\Cache;
use Illuminate\Support\Facades\Event;
use Random\Engine\Mt19937;
use Random\Randomizer;
use Spoolrail\Spoolrail\Contracts\CanBatchSettlement;
use Spoolrail\Spoolrail\Contracts\CanClose;
use Spoolrail\Spoolrail\Contracts\CanWaitForConsumerIo;
use Spoolrail\Spoolrail\Contracts\Driver;
use Spoolrail\Spoolrail\Delivery;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Spoolrail\Spoolrail\Exceptions\InvalidMessageException;
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\Jobs\HandleMessageJob;
use Spoolrail\Spoolrail\Message;
use Spoolrail\Spoolrail\MessageEnvelope;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionConsumer;
use Spoolrail\Spoolrail\Tests\Concerns\RecordsConsumerFailures;
use Spoolrail\Spoolrail\Tests\Fixtures\RecordingMessageHandler;

uses(RecordsConsumerFailures::class);

beforeEach(function (): void {
    config()->set('spoolrail.connections.property_runtime', ['driver' => 'property_runtime']);
    config()->set('spoolrail.consumer.exception_cooldown', 0);
    config()->set('spoolrail.handoff_idempotency.expiry', 600);
    RecordingMessageHandler::reset();
});

test('settles every delivery in order and drains cleanly across randomized failures and shutdown', function (int $seed): void {
    // --- Arrange ---
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('property_runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('property_runtime');

    // --- Act & Assert ---
    runConsumerPropertySeed($seed, batchSettlement: false, reportedFailures: $this->consumerFailures);
})->with(consumerPropertySeeds());

test('settles every delivery in order and drains cleanly with batched acknowledgments across randomized failures and shutdown', function (int $seed): void {
    // --- Arrange ---
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('property_runtime');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('property_runtime');

    // --- Act & Assert ---
    runConsumerPropertySeed($seed, batchSettlement: true, reportedFailures: $this->consumerFailures);
})->with(consumerPropertySeeds());

/** @return array<string, array{0: int}> */
function consumerPropertySeeds(): array
{
    $seeds = [];

    foreach (range(1, 25) as $seed) {
        $seeds["seed $seed"] = [$seed];
    }

    return $seeds;
}

/** @param list<Throwable> $reportedFailures */
function runConsumerPropertySeed(int $seed, bool $batchSettlement, array &$reportedFailures): void
{
    $lockStore = new ArrayStore;
    $storeName = "property_consumer_locks_$seed";
    Cache::extend($storeName, static fn (): Repository => Cache::repository($lockStore));
    config()->set("cache.stores.$storeName", ['driver' => $storeName]);
    config()->set('spoolrail.handoff_idempotency.cache_store', $storeName);

    $random = new Randomizer(new Mt19937($seed));
    $subscriptions = ['warehouse-orders', 'billing-orders'];
    $oracle = new ConsumerPropertyOracle($seed, $random, $subscriptions, $lockStore);

    $queue = Mockery::mock(Queue::class);
    $queue->shouldReceive('push')->andReturnUsing(
        static function (object $job) use ($oracle): void {
            if (! $job instanceof HandleMessageJob) {
                $oracle->recordViolation('unexpected non-HandleMessageJob pushed to queue');

                return;
            }

            $oracle->onQueuePush($job->message);
        },
    );
    app()->instance(
        QueueFactory::class,
        Mockery::mock(QueueFactory::class, static function ($mock) use ($queue): void {
            $mock->shouldReceive('connection')->andReturn($queue);
        }),
    );

    Spoolrail::discardInvalidMessagesWhen(
        static fn (array $payload): bool => ($payload['discard'] ?? false) === true,
    );

    $discardedReceipts = [];
    Event::listen(MessageLogged::class, static function (MessageLogged $event) use (&$discardedReceipts, $oracle): void {
        $receipt = $event->context['transport_message_id'] ?? null;

        if (! is_string($receipt)) {
            return;
        }

        if ($event->level === 'error' && str_contains($event->message, 'discarded an invalid message')) {
            $discardedReceipts[] = $receipt;

            return;
        }

        if (
            $event->level === 'warning'
            && str_contains($event->message, 'deferred a message because its Queue handoff is already in progress')
        ) {
            $oracle->onHandoffDeferredInProgress($receipt);
        }
    });

    $consumer = app(PropertyClockedConsumer::class);
    $oracle->attachConsumer($consumer);

    $driver = $batchSettlement
        ? new BatchingConsumerPropertyDriver($oracle, $random->getInt(2, 3))
        : new SingleConsumerPropertyDriver($oracle);

    Spoolrail::extend(
        'property_runtime',
        static fn (Application $_app, array $_config, string $_connection): Driver => $driver,
    );

    try {
        $consumer->consume($subscriptions);
    } catch (Throwable $exception) {
        $oracle->recordViolation('consumer aborted unexpectedly: '.$exception::class.': '.$exception->getMessage());

        throw new RuntimeException($oracle->formatFailureReport(), previous: $exception);
    }

    $oracle->assertFinalInvariants($discardedReceipts, $reportedFailures);
}

class SimulatedPropertyFailure extends RuntimeException {}

class PropertyLoopLimitExceeded extends Error {}

class PropertyClockedConsumer extends SubscriptionConsumer
{
    public float $clock = 0.0;

    private int $nowCalls = 0;

    #[Override]
    protected function now(): float
    {
        $this->nowCalls++;

        if ($this->nowCalls > 2000) {
            throw new PropertyLoopLimitExceeded('Consumer exceeded maximum loop iterations without terminating.');
        }

        return $this->clock;
    }
}

class ConsumerPropertyOracle
{
    private const int MAX_IO_TICKS = 120;

    private ?PropertyClockedConsumer $consumer = null;

    private int $stopAtTick;

    private int $ioTicks = 0;

    private int $nextBatchId = 1;

    private int $nextReceiptSequence = 1;

    private int $nextMessageSequence = 1;

    private bool $stopping = false;

    public int $closeCount = 0;

    /** @var list<string> */
    private array $trace = [];

    /** @var list<string> */
    private array $violations = [];

    /** @var array<string, list<string>> */
    private array $knownMessageIdsBySubscription = [];

    /** @var array<string, true> */
    private array $queuedKeys = [];

    /** @var array<string, Lock> */
    private array $competingLocks = [];

    /** @var array<string, array{subscription: string, batchId: int, index: int, kind: string, messageId: ?string, afterStop: bool, deferredInProgress: bool, queuePushFailed: bool, pushed: bool, settlement: ?string, ackConfirmed: bool, ackFailed: bool}> */
    private array $deliveries = [];

    /** @var array<int, list<string>> */
    private array $batchReceipts = [];

    /** @var array<string, int> */
    private array $inFlightReceives = [];

    /** @var array<string, int> */
    private array $inFlightAcks = [];

    /** @var array<string, int> */
    private array $inFlightReleases = [];

    /** @var array<string, array<string, true>> */
    private array $awaitingAckByLane = [];

    /** @var array<string, array<string, true>> */
    private array $unsettledByLane = [];

    /** @var list<Closure(): void> */
    private array $pendingOperations = [];

    /** @param list<string> $subscriptions */
    public function __construct(
        private int $seed,
        private Randomizer $random,
        array $subscriptions,
        private ArrayStore $lockStore,
    ) {
        $this->stopAtTick = $this->random->getInt(12, 24);

        foreach ($subscriptions as $subscription) {
            $this->knownMessageIdsBySubscription[$subscription] = [];
            $this->inFlightReceives[$subscription] = 0;
            $this->inFlightAcks[$subscription] = 0;
            $this->inFlightReleases[$subscription] = 0;
            $this->awaitingAckByLane[$subscription] = [];
            $this->unsettledByLane[$subscription] = [];
        }
    }

    public function attachConsumer(PropertyClockedConsumer $consumer): void
    {
        $this->consumer = $consumer;
    }

    public function recordViolation(string $message): void
    {
        $this->violations[] = $message;
    }

    public function onHandoffDeferredInProgress(string $receipt): void
    {
        if (! isset($this->deliveries[$receipt])) {
            $this->recordViolation("in-progress deferral logged for unknown receipt [$receipt]");

            return;
        }

        $meta = $this->deliveries[$receipt];
        $key = "{$meta['subscription']}:{$meta['messageId']}";

        $this->check(
            $meta['kind'] === 'valid' && isset($this->competingLocks[$key]),
            "delivery [$receipt] was deferred as in progress without an active competing lock",
        );

        $this->deliveries[$receipt]['deferredInProgress'] = true;
        $this->record("deferredInProgress:$receipt");
    }

    /**
     * @param  Closure(list<Delivery<string>>): void  $received
     * @param  Closure(Throwable): void  $fail
     */
    public function startReceive(string $subscription, Closure $received, Closure $fail): void
    {
        $this->check(
            ! $this->stopping,
            "receive started on [$subscription] after stop()",
        );
        $this->check(
            $this->inFlightReceives[$subscription] === 0,
            "concurrent receive started on [$subscription]",
        );
        $this->check(
            $this->unsettledByLane[$subscription] === [],
            "receive started on [$subscription] while unsettled deliveries remained",
        );

        $this->inFlightReceives[$subscription]++;
        $this->record("startReceive:$subscription");

        $this->pendingOperations[] = function () use ($subscription, $received, $fail): void {
            $this->inFlightReceives[$subscription]--;

            if ($this->random->getInt(1, 100) <= 20) {
                $this->record("receiveFailed:$subscription");
                $fail(new SimulatedPropertyFailure("Simulated receive failure on $subscription"));

                return;
            }

            if ($this->random->getInt(1, 100) <= 15) {
                $this->record("receiveEmpty:$subscription");
                $received([]);

                return;
            }

            $deliveries = $this->generateBatch($subscription);
            $receipts = array_map(
                static fn (Delivery $delivery): string => $delivery->receipt,
                $deliveries,
            );
            $this->record("received:$subscription:".implode(',', $receipts));
            $received($deliveries);
        };
    }

    /**
     * @param  Delivery<string>  $delivery
     * @param  Closure(): void  $acknowledged
     * @param  Closure(Throwable): void  $fail
     */
    public function startSingleAck(Delivery $delivery, Closure $acknowledged, Closure $fail): void
    {
        $subscription = $this->validateAckStart([$delivery], maxBatchSize: 1);

        if ($subscription === null) {
            return;
        }

        $this->pendingOperations[] = function () use ($delivery, $subscription, $acknowledged, $fail): void {
            $this->inFlightAcks[$subscription]--;
            unset($this->unsettledByLane[$subscription][$delivery->receipt]);

            if ($this->random->getInt(1, 100) <= 20) {
                $this->deliveries[$delivery->receipt]['ackFailed'] = true;
                $this->record("ackFailed:{$delivery->receipt}");
                $fail(new SimulatedPropertyFailure("Simulated ack failure for {$delivery->receipt}"));

                return;
            }

            $this->deliveries[$delivery->receipt]['ackConfirmed'] = true;
            $this->record("acked:{$delivery->receipt}");
            $acknowledged();
        };
    }

    /**
     * @param  list<Delivery<string>>  $deliveries
     * @param  Closure(list<Delivery<string>>, ?Throwable): void  $settled
     */
    public function startBatchAck(array $deliveries, int $maxBatchSize, Closure $settled): void
    {
        $subscription = $this->validateAckStart($deliveries, $maxBatchSize);

        if ($subscription === null) {
            return;
        }

        $receipts = array_map(
            static fn (Delivery $delivery): string => $delivery->receipt,
            $deliveries,
        );

        $this->pendingOperations[] = function () use ($deliveries, $receipts, $subscription, $settled): void {
            $this->inFlightAcks[$subscription]--;

            foreach ($receipts as $receipt) {
                unset($this->unsettledByLane[$subscription][$receipt]);
            }

            $roll = $this->random->getInt(1, 100);

            if ($roll <= 20) {
                foreach ($receipts as $receipt) {
                    $this->deliveries[$receipt]['ackFailed'] = true;
                }

                $this->record('ackBatchFailed:'.implode(',', $receipts));
                $settled([], new SimulatedPropertyFailure('Simulated full batch ack failure'));

                return;
            }

            if ($roll <= 40 && count($deliveries) >= 2) {
                $shuffled = $this->random->shuffleArray($deliveries);
                $confirmedCount = $this->random->getInt(1, count($deliveries) - 1);
                $confirmed = array_slice($shuffled, 0, $confirmedCount);
                $confirmedLookup = [];

                foreach ($confirmed as $delivery) {
                    $this->deliveries[$delivery->receipt]['ackConfirmed'] = true;
                    $confirmedLookup[$delivery->receipt] = true;
                }

                foreach ($receipts as $receipt) {
                    if (! isset($confirmedLookup[$receipt])) {
                        $this->deliveries[$receipt]['ackFailed'] = true;
                    }
                }

                $confirmedReceipts = array_map(
                    static fn (Delivery $delivery): string => $delivery->receipt,
                    $confirmed,
                );
                $this->record('ackBatchPartial:'.implode(',', $confirmedReceipts).'/'.implode(',', $receipts));
                $settled($confirmed, new SimulatedPropertyFailure('Simulated partial batch ack failure'));

                return;
            }

            foreach ($receipts as $receipt) {
                $this->deliveries[$receipt]['ackConfirmed'] = true;
            }

            $this->record('ackBatchSucceeded:'.implode(',', $receipts));
            $settled($deliveries, null);
        };
    }

    /**
     * @param  list<Delivery<string>>  $deliveries
     * @param  Closure(): void  $released
     * @param  Closure(Throwable): void  $fail
     */
    public function startRelease(array $deliveries, Closure $released, Closure $fail): void
    {
        if ($deliveries === []) {
            $this->recordViolation('release started with empty deliveries');

            return;
        }

        foreach ($deliveries as $delivery) {
            if (! isset($this->deliveries[$delivery->receipt])) {
                $this->recordViolation("release started with unknown delivery [{$delivery->receipt}]");

                return;
            }
        }

        $subscription = $this->deliveries[$deliveries[0]->receipt]['subscription'];

        $this->check(
            $this->inFlightReleases[$subscription] === 0,
            "concurrent release started on [$subscription]",
        );
        $this->check(
            $this->inFlightAcks[$subscription] === 0,
            "release started on [$subscription] while an acknowledgment was still in flight",
        );
        $this->check(
            $this->awaitingAckByLane[$subscription] === [],
            "release started on [$subscription] while handed-off deliveries were still awaiting acknowledgment",
        );

        $receipts = [];

        foreach ($deliveries as $delivery) {
            $meta = $this->deliveries[$delivery->receipt];

            $this->check(
                $meta['subscription'] === $subscription,
                "release mixed subscriptions on [$subscription]",
            );
            $this->check(
                $meta['settlement'] === null,
                "delivery [{$delivery->receipt}] was already settled as [{$meta['settlement']}] before release",
            );
            $this->check(
                ! $meta['pushed'],
                "delivery [{$delivery->receipt}] was pushed to queue and then released",
            );
            $this->check(
                $this->isReleaseJustified($delivery->receipt),
                "delivery [{$delivery->receipt}] ({$meta['kind']}) was released without a qualifying failure or shutdown",
            );

            $this->deliveries[$delivery->receipt]['settlement'] = 'release';
            $receipts[] = $delivery->receipt;
        }

        $this->inFlightReleases[$subscription]++;
        $this->record("startRelease:$subscription:".implode(',', $receipts));

        $this->pendingOperations[] = function () use ($receipts, $subscription, $released, $fail): void {
            $this->inFlightReleases[$subscription]--;

            foreach ($receipts as $receipt) {
                unset($this->unsettledByLane[$subscription][$receipt]);
            }

            if ($this->random->getInt(1, 100) <= 20) {
                $this->record('releaseFailed:'.implode(',', $receipts));
                $fail(new SimulatedPropertyFailure('Simulated release failure'));

                return;
            }

            $this->record('released:'.implode(',', $receipts));
            $released();
        };
    }

    public function onQueuePush(Message $message): void
    {
        $receipt = $message->transport?->transportMessageId;
        $subscription = $message->transport?->subscription;

        if (! is_string($receipt) || ! is_string($subscription) || ! isset($this->deliveries[$receipt])) {
            $this->recordViolation('queue push carried unknown transport metadata');

            return;
        }

        if ($this->consumer instanceof PropertyClockedConsumer && $this->random->getInt(1, 100) <= 25) {
            $delay = $this->random->getInt(4, 12) / 10;
            $this->consumer->clock += $delay;
            $this->record("slowPush:$receipt:+{$delay}s");
        }

        $meta = $this->deliveries[$receipt];
        $key = "$subscription:$message->id";

        $this->check(
            ! $meta['afterStop'],
            "delivery [$receipt] arrived after stop() but was pushed to queue",
        );
        $this->check(
            $meta['kind'] === 'valid',
            "non-valid delivery [$receipt] ({$meta['kind']}) was pushed to queue",
        );
        $this->check(
            ! isset($this->competingLocks[$key]),
            "delivery [$receipt] was pushed while competing attempt lock [$key] was held",
        );
        $this->check(
            $this->inFlightAcks[$subscription] === 0,
            "delivery [$receipt] was pushed while an acknowledgment was still in flight on [$subscription]",
        );
        $this->check(
            ! isset($this->queuedKeys[$key]),
            "duplicate queue push for [$key] via delivery [$receipt]",
        );

        $this->checkEarlierBatchMembersDidNotFail($meta['batchId'], $meta['index'], $receipt);

        if ($this->random->getInt(1, 100) <= 15) {
            $this->deliveries[$receipt]['queuePushFailed'] = true;
            $this->record("queuePushFailed:$receipt");

            throw new SimulatedPropertyFailure("Simulated queue outage for $receipt");
        }

        $this->queuedKeys[$key] = true;
        $this->deliveries[$receipt]['pushed'] = true;
        $this->awaitingAckByLane[$subscription][$receipt] = true;
        $this->record("queuePushed:$receipt:$message->id");
    }

    public function waitForIo(): void
    {
        $this->ioTicks++;

        if ($this->ioTicks > self::MAX_IO_TICKS) {
            throw new PropertyLoopLimitExceeded('Consumer exceeded maximum I/O ticks without draining after stop().');
        }

        $deltas = [0.0, 0.3, 0.6, 1.2, 2.5];
        $delta = $deltas[$this->random->getInt(0, count($deltas) - 1)];

        if ($this->consumer instanceof PropertyClockedConsumer) {
            $this->consumer->clock += $delta;
        }

        if (! $this->stopping && $this->ioTicks >= $this->stopAtTick) {
            $this->stopping = true;
            $this->record("stop@tick{$this->ioTicks}");
            $this->consumer?->stop();
        }

        if ($this->competingLocks !== [] && $this->random->getInt(1, 100) <= 45) {
            $lockKeys = array_keys($this->competingLocks);
            $keyToRelease = $lockKeys[$this->random->getInt(0, count($lockKeys) - 1)];
            $this->competingLocks[$keyToRelease]->release();
            unset($this->competingLocks[$keyToRelease]);
            $this->record("releaseCompetingLock:$keyToRelease");
        }

        if ($this->pendingOperations === []) {
            if ($this->consumer instanceof PropertyClockedConsumer) {
                $this->consumer->clock += 1.5;
            }

            return;
        }

        $index = $this->random->getInt(0, count($this->pendingOperations) - 1);
        $operation = $this->pendingOperations[$index];
        array_splice($this->pendingOperations, $index, 1);

        $operation();
    }

    public function close(): void
    {
        $this->closeCount++;
        $this->record('close');
        $this->pendingOperations = [];

        foreach ($this->competingLocks as $lock) {
            $lock->release();
        }

        $this->competingLocks = [];
    }

    /**
     * @param  list<string>  $discardedReceipts
     * @param  list<Throwable>  $reportedFailures
     */
    public function assertFinalInvariants(array $discardedReceipts, array $reportedFailures): void
    {
        $this->check($this->stopping, 'consumer exited before stop() was requested');
        $this->check($this->closeCount === 1, "expected driver close() once, got {$this->closeCount}");

        foreach ($this->inFlightAcks as $subscription => $count) {
            $this->check($count === 0, "lane [$subscription] exited with in-flight acks");
        }

        foreach ($this->inFlightReleases as $subscription => $count) {
            $this->check($count === 0, "lane [$subscription] exited with in-flight releases");
        }

        foreach ($reportedFailures as $failure) {
            $cause = $failure->getPrevious();
            $this->check(
                $failure instanceof ConsumerException
                && ($cause instanceof SimulatedPropertyFailure || $cause instanceof InvalidMessageException),
                'unexpected failure reported: '.$failure::class.' (cause: '.($cause instanceof Throwable ? $cause::class.': '.$cause->getMessage() : 'none').')',
            );
        }

        $expectedDiscards = [];

        foreach ($this->deliveries as $receipt => $meta) {
            $this->check(
                $meta['settlement'] !== null,
                "delivery [$receipt] was never settled before shutdown",
            );

            if ($meta['afterStop']) {
                $this->check(
                    $meta['settlement'] === 'release',
                    "delivery [$receipt] arrived after stop() and must be released, got [{$meta['settlement']}]",
                );
            }

            if ($meta['kind'] === 'retryable_invalid') {
                $this->check(
                    $meta['settlement'] === 'release',
                    "retryable invalid delivery [$receipt] must be released, got [{$meta['settlement']}]",
                );
            }

            if (
                $meta['index'] === 0
                && ! $meta['afterStop']
                && in_array($meta['kind'], ['malformed_json', 'discardable_invalid'], true)
            ) {
                $this->check(
                    $meta['settlement'] === 'ack',
                    "non-retryable batch head [$receipt] ({$meta['kind']}) must be acknowledged, got [{$meta['settlement']}]",
                );
            }

            if ($meta['kind'] === 'malformed_json' && $meta['ackConfirmed']) {
                $expectedDiscards[] = $receipt;
            }
        }

        sort($expectedDiscards);
        sort($discardedReceipts);

        $this->check(
            $discardedReceipts === $expectedDiscards,
            'discarded malformed log receipts ['.implode(',', $discardedReceipts).'] did not match confirmed malformed acks ['.implode(',', $expectedDiscards).']',
        );

        expect($this->violations)->toBe([], $this->formatFailureReport());
    }

    public function formatFailureReport(): string
    {
        $violations = implode("\n- ", $this->violations);
        $trace = implode("\n", $this->trace);

        return "Seed {$this->seed} violated invariants:\n- $violations\n\nTrace:\n$trace";
    }

    /** @return list<Delivery<string>> */
    private function generateBatch(string $subscription): array
    {
        $batchId = $this->nextBatchId++;
        $batchSize = $this->random->getInt(1, 4);
        $deliveries = [];
        $receipts = [];
        $envelope = new MessageEnvelope;

        for ($index = 0; $index < $batchSize; $index++) {
            $receipt = "$subscription#{$this->nextReceiptSequence}";
            $this->nextReceiptSequence++;
            $roll = $this->random->getInt(1, 100);

            if ($roll <= 15) {
                $kind = 'malformed_json';
                $messageId = null;
                $body = '{broken';
            } elseif ($roll <= 25) {
                $kind = 'discardable_invalid';
                $messageId = null;
                $body = '{"discard":true}';
            } elseif ($roll <= 35) {
                $kind = 'retryable_invalid';
                $messageId = null;
                $body = '{"discard":false}';
            } else {
                $kind = 'valid';
                $known = $this->knownMessageIdsBySubscription[$subscription];

                if ($known !== [] && $this->random->getInt(1, 100) <= 35) {
                    $messageId = $known[$this->random->getInt(0, count($known) - 1)];
                } else {
                    $sequence = str_pad((string) $this->nextMessageSequence++, 12, '0', STR_PAD_LEFT);
                    $messageId = "00000000-0000-7000-8000-$sequence";
                    $this->knownMessageIdsBySubscription[$subscription][] = $messageId;

                    if ($this->random->getInt(1, 100) <= 20) {
                        $this->acquireCompetingAttemptLock($subscription, $messageId);
                    }
                }

                $message = Message::fromEnvelope(
                    id: $messageId,
                    type: 'order.created',
                    payload: ['reference' => $receipt],
                    publishedAt: CarbonImmutable::parse('2026-08-28T12:00:00Z'),
                );
                $body = $envelope->encode($message);
            }

            $this->deliveries[$receipt] = [
                'subscription' => $subscription,
                'batchId' => $batchId,
                'index' => $index,
                'kind' => $kind,
                'messageId' => $messageId,
                'afterStop' => $this->stopping,
                'deferredInProgress' => false,
                'queuePushFailed' => false,
                'pushed' => false,
                'settlement' => null,
                'ackConfirmed' => false,
                'ackFailed' => false,
            ];
            $this->unsettledByLane[$subscription][$receipt] = true;
            $receipts[] = $receipt;
            $deliveries[] = new Delivery(
                body: $body,
                receipt: $receipt,
                transportMessageId: $receipt,
            );
        }

        $this->batchReceipts[$batchId] = $receipts;

        return $deliveries;
    }

    /** @param list<Delivery<string>> $deliveries */
    private function validateAckStart(array $deliveries, int $maxBatchSize): ?string
    {
        if ($deliveries === []) {
            $this->recordViolation('ack started with empty deliveries');

            return null;
        }

        foreach ($deliveries as $delivery) {
            if (! isset($this->deliveries[$delivery->receipt])) {
                $this->recordViolation("ack started with unknown delivery [{$delivery->receipt}]");

                return null;
            }
        }

        $this->check(
            count($deliveries) <= $maxBatchSize,
            'ack batch exceeded configured settlementBatchSize',
        );

        $subscription = $this->deliveries[$deliveries[0]->receipt]['subscription'];

        $this->check(
            $this->inFlightAcks[$subscription] === 0,
            "concurrent ack started on [$subscription]",
        );

        $receipts = [];

        foreach ($deliveries as $delivery) {
            $meta = $this->deliveries[$delivery->receipt];

            $this->check(
                $meta['subscription'] === $subscription,
                "ack mixed subscriptions on [$subscription]",
            );
            $this->check(
                $meta['settlement'] === null,
                "delivery [{$delivery->receipt}] was already settled as [{$meta['settlement']}] before ack",
            );
            $this->check(
                ! $meta['afterStop'],
                "delivery [{$delivery->receipt}] arrived after stop() and must not be acknowledged",
            );
            $this->check(
                $meta['kind'] !== 'retryable_invalid',
                "retryable invalid delivery [{$delivery->receipt}] must not be acknowledged",
            );

            if ($meta['kind'] === 'valid') {
                $key = "$subscription:{$meta['messageId']}";
                $this->check(
                    isset($this->queuedKeys[$key]),
                    "valid delivery [{$delivery->receipt}] acknowledged without ever being queued",
                );
            }

            $this->checkEarlierBatchMembersWereAcknowledged($meta['batchId'], $meta['index'], $delivery->receipt);
            $this->checkLaterBatchMembersWereNotReleased($meta['batchId'], $meta['index'], $delivery->receipt);

            $this->deliveries[$delivery->receipt]['settlement'] = 'ack';
            unset($this->awaitingAckByLane[$subscription][$delivery->receipt]);
            $receipts[] = $delivery->receipt;
        }

        $this->inFlightAcks[$subscription]++;
        $this->record("startAck:$subscription:".implode(',', $receipts));

        return $subscription;
    }

    private function isReleaseJustified(string $receipt): bool
    {
        $meta = $this->deliveries[$receipt];

        if ($meta['afterStop'] || $meta['kind'] === 'retryable_invalid' || $meta['queuePushFailed'] || $meta['deferredInProgress']) {
            return true;
        }

        $batch = $this->batchReceipts[$meta['batchId']];

        for ($earlierIndex = 0; $earlierIndex < $meta['index']; $earlierIndex++) {
            $earlier = $this->deliveries[$batch[$earlierIndex]];

            if (
                $earlier['settlement'] === 'release'
                || $earlier['ackFailed']
                || $earlier['queuePushFailed']
                || $earlier['deferredInProgress']
                || $earlier['kind'] === 'retryable_invalid'
            ) {
                return true;
            }
        }

        return false;
    }

    private function checkEarlierBatchMembersWereAcknowledged(int $batchId, int $index, string $receipt): void
    {
        for ($earlierIndex = 0; $earlierIndex < $index; $earlierIndex++) {
            $earlierReceipt = $this->batchReceipts[$batchId][$earlierIndex];
            $earlier = $this->deliveries[$earlierReceipt];

            $this->check(
                $earlier['settlement'] === 'ack' && ! $earlier['ackFailed'],
                "delivery [$receipt] was acknowledged after earlier batch member [$earlierReceipt] failed or was not acknowledged (state: ".($earlier['settlement'] ?? 'unsettled').')',
            );
        }
    }

    private function checkLaterBatchMembersWereNotReleased(int $batchId, int $index, string $receipt): void
    {
        $batch = $this->batchReceipts[$batchId];

        for ($laterIndex = $index + 1, $count = count($batch); $laterIndex < $count; $laterIndex++) {
            $laterReceipt = $batch[$laterIndex];
            $later = $this->deliveries[$laterReceipt];

            $this->check(
                $later['settlement'] !== 'release',
                "delivery [$receipt] was acknowledged after later batch member [$laterReceipt] had already started releasing",
            );
        }
    }

    private function checkEarlierBatchMembersDidNotFail(int $batchId, int $index, string $receipt): void
    {
        for ($earlierIndex = 0; $earlierIndex < $index; $earlierIndex++) {
            $earlierReceipt = $this->batchReceipts[$batchId][$earlierIndex];
            $earlier = $this->deliveries[$earlierReceipt];

            $this->check(
                $earlier['settlement'] !== 'release'
                && ! $earlier['ackFailed']
                && ! $earlier['queuePushFailed']
                && ! $earlier['deferredInProgress']
                && $earlier['kind'] !== 'retryable_invalid',
                "delivery [$receipt] progressed even though earlier batch member [$earlierReceipt] failed",
            );
        }
    }

    private function acquireCompetingAttemptLock(string $subscription, string $messageId): void
    {
        $lockKey = 'spoolrail:handoff:'.hash('xxh128', "$subscription:$messageId").':attempt';
        $lock = $this->lockStore->lock($lockKey, 60);

        if ($lock->get()) {
            $this->competingLocks["$subscription:$messageId"] = $lock;
            $this->record("acquireCompetingLock:$subscription:$messageId");
        }
    }

    private function record(string $event): void
    {
        $this->trace[] = $event;
    }

    private function check(bool $condition, string $message): void
    {
        if (! $condition) {
            $this->recordViolation($message);
        }
    }
}

/** @implements Driver<string> */
class SingleConsumerPropertyDriver implements CanClose, CanWaitForConsumerIo, Driver
{
    public function __construct(protected ConsumerPropertyOracle $oracle) {}

    public function publish(
        string $topic,
        string $body,
        array $headers,
        ?string $orderingKey = null,
    ): void {}

    public function receive(string $subscription, Closure $received, Closure $fail): void
    {
        $this->oracle->startReceive($subscription, $received, $fail);
    }

    public function acknowledge(Delivery $delivery, Closure $acknowledged, Closure $fail): void
    {
        $this->oracle->startSingleAck($delivery, $acknowledged, $fail);
    }

    public function release(Delivery $delivery, Closure $released, Closure $fail): void
    {
        $this->oracle->startRelease([$delivery], $released, $fail);
    }

    public function waitForConsumerIo(): void
    {
        $this->oracle->waitForIo();
    }

    public function close(): void
    {
        $this->oracle->close();
    }
}

/** @implements CanBatchSettlement<string> */
class BatchingConsumerPropertyDriver extends SingleConsumerPropertyDriver implements CanBatchSettlement
{
    /** @param positive-int $batchSize */
    public function __construct(
        ConsumerPropertyOracle $oracle,
        private int $batchSize,
    ) {
        parent::__construct($oracle);
    }

    #[Override]
    public function acknowledge(Delivery $delivery, Closure $acknowledged, Closure $fail): void
    {
        $this->oracle->recordViolation("single acknowledge() called on batching driver for [{$delivery->receipt}]");
        parent::acknowledge($delivery, $acknowledged, $fail);
    }

    #[Override]
    public function release(Delivery $delivery, Closure $released, Closure $fail): void
    {
        $this->oracle->recordViolation("single release() called on batching driver for [{$delivery->receipt}]");
        parent::release($delivery, $released, $fail);
    }

    public function settlementBatchSize(): int
    {
        return $this->batchSize;
    }

    public function acknowledgeBatch(array $deliveries, Closure $settled): void
    {
        $this->oracle->startBatchAck($deliveries, $this->batchSize, $settled);
    }

    public function releaseBatch(array $deliveries, Closure $released, Closure $fail): void
    {
        $this->oracle->startRelease($deliveries, $released, $fail);
    }
}
