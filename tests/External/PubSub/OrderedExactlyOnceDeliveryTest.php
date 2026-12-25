<?php

declare(strict_types=1);

use Google\ApiCore\ApiException;
use Google\Rpc\Code;
use Illuminate\Queue\Events\JobProcessed;
use Illuminate\Support\Facades\Event;
use Spoolrail\Spoolrail\Contracts\CanBatchSettlement;
use Spoolrail\Spoolrail\Contracts\CanWaitForConsumerIo;
use Spoolrail\Spoolrail\Delivery;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\Message;
use Spoolrail\Spoolrail\PubSub\Receipt;
use Spoolrail\Spoolrail\SpoolrailManager;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionConsumer;
use Spoolrail\Spoolrail\Tests\Concerns\InteractsWithDatabaseQueue;
use Spoolrail\Spoolrail\Tests\Concerns\InteractsWithExternalPubSub;
use Spoolrail\Spoolrail\Tests\Concerns\RecordsConsumerFailures;
use Spoolrail\Spoolrail\Tests\Fixtures\RecordingMessageHandler;

uses(
    InteractsWithDatabaseQueue::class,
    InteractsWithExternalPubSub::class,
    RecordsConsumerFailures::class,
);

test('releases and acknowledges multi-message Pub/Sub batches in default ordered mode', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.pubsub.acknowledgment_deadline', 120);
    app(SpoolrailManager::class)->forgetConnection('pubsub');

    Spoolrail::subscribe(
        $this->externalTopic,
        $this->externalSubscription,
        RecordingMessageHandler::class,
    )->onConnection('pubsub');
    $this->artisan('spoolrail:ensure-topology')->assertSuccessful();

    $connection = Spoolrail::connection('pubsub');

    foreach (range(1, 8) as $index) {
        $connection->publish(
            $this->externalTopic,
            Message::make('order.created', ['sequence' => $index]),
            ['correlation-id' => "batch-$index"],
            orderingKey: "group:$index",
        );
    }

    $driver = $connection->consumerDriver();

    expect($driver)->toBeInstanceOf(CanBatchSettlement::class);
    expect($driver)->toBeInstanceOf(CanWaitForConsumerIo::class);

    // --- Act ---
    $pullBatch = function (int $minimumSize) use ($driver): array {
        /** @var list<Delivery<Receipt>> $matched */
        $matched = [];
        $this->runExternalOperationWithin(90, function () use ($driver, $minimumSize, &$matched): void {
            while (count($matched) < $minimumSize) {
                $batch = null;
                $driver->receive($this->externalSubscription, static function (array $deliveries) use (&$batch): void {
                    $batch = $deliveries;
                }, static function (Throwable $exception): never {
                    throw $exception;
                });

                while ($batch === null) {
                    $driver->waitForConsumerIo();
                }

                if (count($batch) >= $minimumSize) {
                    $matched = $batch;

                    return;
                }

                if ($batch !== []) {
                    $released = false;
                    $driver->releaseBatch(array_column($batch, 'receipt'), static function () use (&$released): void {
                        $released = true;
                    }, static function (Throwable $exception): never {
                        throw $exception;
                    });

                    while (! $released) {
                        $driver->waitForConsumerIo();
                    }
                }
            }
        });

        return $matched;
    };

    $firstBatch = $pullBatch(2);
    $releasedReceipts = array_column($firstBatch, 'receipt');
    $batchReleased = false;
    $driver->releaseBatch($releasedReceipts, static function () use (&$batchReleased): void {
        $batchReleased = true;
    }, static function (Throwable $exception): never {
        throw $exception;
    });
    $this->runExternalOperationWithin(90, static function () use ($driver, &$batchReleased): void {
        while (! $batchReleased) {
            $driver->waitForConsumerIo();
        }
    });

    $secondBatch = $pullBatch(2);
    $ackedReceipts = array_column($secondBatch, 'receipt');
    $settledCalled = false;
    /** @var list<Receipt> $settledReceipts */
    $settledReceipts = [];
    $settlementFailure = null;
    $driver->acknowledgeBatch(
        $ackedReceipts,
        static function (array $confirmed, ?Throwable $failure) use (
            &$settledCalled,
            &$settledReceipts,
            &$settlementFailure,
        ): void {
            $settledCalled = true;
            $settledReceipts = $confirmed;
            $settlementFailure = $failure;
        },
    );
    $this->runExternalOperationWithin(90, static function () use ($driver, &$settledCalled): void {
        while (! $settledCalled) {
            $driver->waitForConsumerIo();
        }
    });

    // --- Assert ---
    $info = $this->externalPubSubSubscription()->info();

    expect($info['enableMessageOrdering'] ?? false)->toBeTrue();
    expect($info['enableExactlyOnceDelivery'] ?? false)->toBeFalse();
    expect(count($releasedReceipts))->toBeGreaterThanOrEqual(2);
    expect(count($ackedReceipts))->toBeGreaterThanOrEqual(2);
    expect($settledReceipts)->toBe($ackedReceipts);
    expect($settlementFailure)->toBeNull();
    expect($secondBatch[0]->headers['correlation-id'] ?? null)->toStartWith('batch-');
    expect($secondBatch[0]->orderingKey)->toStartWith('group:');
    expect($secondBatch[0]->transportMessageId)->not->toBeEmpty();
    expect($secondBatch[0]->transportPublishedAt)->not->toBeNull();
});

test('preserves ordered Pub/Sub delivery after releasing a message on handoff failure before the ack deadline expires', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'sync');
    config()->set('spoolrail.connections.pubsub.acknowledgment_deadline', 120);
    app(SpoolrailManager::class)->forgetConnection('pubsub');
    RecordingMessageHandler::reset();
    RecordingMessageHandler::$handlerFailuresRemaining = 1;

    Spoolrail::subscribe(
        $this->externalTopic,
        $this->externalSubscription,
        RecordingMessageHandler::class,
    )->onConnection('pubsub');
    $this->artisan('spoolrail:ensure-topology')->assertSuccessful();

    foreach (['first', 'second', 'third'] as $reference) {
        Spoolrail::connection('pubsub')->publish(
            $this->externalTopic,
            Message::make('order.created', ['reference' => $reference]),
            orderingKey: 'order:42',
        );
    }

    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, static function () use ($consumer): void {
        if (count(RecordingMessageHandler::$messages) === 3) {
            $consumer->stop();
        }
    });

    // --- Act ---
    $this->runExternalOperationWithin(90, function () use ($consumer): void {
        $consumer->consume([$this->externalSubscription]);
    });

    // --- Assert ---
    expect(array_map(
        static fn (Message $message): mixed => $message->payload['reference'] ?? null,
        RecordingMessageHandler::$attemptedMessages,
    ))->toBe(['first', 'first', 'second', 'third']);
    expect(array_map(
        static fn (Message $message): mixed => $message->payload['reference'] ?? null,
        RecordingMessageHandler::$messages,
    ))->toBe(['first', 'second', 'third']);
    expect($this->consumerFailures)->toHaveCount(1);
    expect($this->consumerFailures[0])->toBeInstanceOf(ConsumerException::class);
});

test('handles an empty production REST pull and then receives a default-ordered delivery', function (): void {
    // --- Arrange ---
    Spoolrail::subscribe(
        $this->externalTopic,
        $this->externalSubscription,
        RecordingMessageHandler::class,
    )->onConnection('pubsub');
    $this->artisan('spoolrail:ensure-topology')->assertSuccessful();
    $connection = Spoolrail::connection('pubsub');
    $driver = $connection->consumerDriver();

    expect($driver)->toBeInstanceOf(CanWaitForConsumerIo::class);

    // --- Act ---
    $emptyPullCompleted = false;
    /** @var list<Delivery<Receipt>> $emptyDeliveries */
    $emptyDeliveries = [];
    $driver->receive(
        $this->externalSubscription,
        static function (array $deliveries) use (&$emptyPullCompleted, &$emptyDeliveries): void {
            $emptyPullCompleted = true;
            $emptyDeliveries = $deliveries;
        },
        static function (Throwable $exception): never {
            throw $exception;
        },
    );
    $this->runExternalOperationWithin(90, static function () use ($driver, &$emptyPullCompleted): void {
        while (! $emptyPullCompleted) {
            $driver->waitForConsumerIo();
        }
    });

    $published = $connection->publish(
        $this->externalTopic,
        Message::make('order.created', ['sequence' => 'after-empty-pull']),
    );

    /** @var Delivery<Receipt>|null $received */
    $received = null;
    $this->runExternalOperationWithin(90, function () use ($driver, &$received): void {
        $receiving = false;

        while (! $received instanceof Delivery) {
            if (! $receiving) {
                $receiving = true;
                $driver->receive(
                    $this->externalSubscription,
                    static function (array $deliveries) use (&$received, &$receiving): void {
                        $received = $deliveries[0] ?? null;
                        $receiving = false;
                    },
                    static function (Throwable $exception): never {
                        throw $exception;
                    },
                );
            }

            $driver->waitForConsumerIo();
        }
    });

    $acknowledged = false;
    $driver->acknowledge(
        $received->receipt,
        static function () use (&$acknowledged): void {
            $acknowledged = true;
        },
        static function (Throwable $exception): never {
            throw $exception;
        },
    );
    $this->runExternalOperationWithin(90, static function () use ($driver, &$acknowledged): void {
        while (! $acknowledged) {
            $driver->waitForConsumerIo();
        }
    });

    // --- Assert ---
    expect($emptyDeliveries)->toBe([]);
    expect(json_decode($received->body, true, flags: JSON_THROW_ON_ERROR)['id'])
        ->toBe($published->id);
    expect($received->orderingKey)->toBe('spoolrail');
});

test('settles valid deliveries while surfacing live exactly-once partial acknowledgment failures', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.pubsub.exactly_once', true);
    config()->set('spoolrail.connections.pubsub.acknowledgment_deadline', 120);
    app(SpoolrailManager::class)->forgetConnection('pubsub');

    Spoolrail::subscribe(
        $this->externalTopic,
        $this->externalSubscription,
        RecordingMessageHandler::class,
    )->onConnection('pubsub');
    $this->artisan('spoolrail:ensure-topology')->assertSuccessful();
    $connection = Spoolrail::connection('pubsub');
    $stalePublished = $connection->publish(
        $this->externalTopic,
        Message::make('order.created', ['sequence' => 'stale']),
        orderingKey: 'order:stale',
    );
    $driver = $connection->consumerDriver();

    expect($driver)->toBeInstanceOf(CanBatchSettlement::class);
    expect($driver)->toBeInstanceOf(CanWaitForConsumerIo::class);

    // --- Act ---
    $pullDelivery = function (string $messageId) use ($driver): Delivery {
        /** @var Delivery<Receipt>|null $matched */
        $matched = null;
        $this->runExternalOperationWithin(90, function () use ($driver, $messageId, &$matched): void {
            $receiving = false;

            while (! $matched instanceof Delivery) {
                if (! $receiving) {
                    $receiving = true;
                    $driver->receive(
                        $this->externalSubscription,
                        static function (array $deliveries) use ($messageId, &$matched, &$receiving): void {
                            foreach ($deliveries as $delivery) {
                                /** @var array{id: string} $envelope */
                                $envelope = json_decode($delivery->body, true, flags: JSON_THROW_ON_ERROR);

                                if ($envelope['id'] === $messageId) {
                                    $matched = $delivery;
                                }
                            }

                            $receiving = false;
                        },
                        static function (Throwable $exception): never {
                            throw $exception;
                        },
                    );
                }

                $driver->waitForConsumerIo();
            }
        });

        return $matched;
    };

    $staleDelivery = $pullDelivery($stalePublished->id);

    $released = false;
    $driver->release(
        $staleDelivery->receipt,
        static function () use (&$released): void {
            $released = true;
        },
        static function (Throwable $exception): never {
            throw $exception;
        },
    );
    $this->runExternalOperationWithin(90, static function () use ($driver, &$released): void {
        while (! $released) {
            $driver->waitForConsumerIo();
        }
    });

    $redeliveredStale = $pullDelivery($stalePublished->id);

    $redeliverySettled = false;
    $driver->acknowledge(
        $redeliveredStale->receipt,
        static function () use (&$redeliverySettled): void {
            $redeliverySettled = true;
        },
        static function (Throwable $exception): never {
            throw $exception;
        },
    );
    $this->runExternalOperationWithin(90, static function () use ($driver, &$redeliverySettled): void {
        while (! $redeliverySettled) {
            $driver->waitForConsumerIo();
        }
    });

    $validPublished = $connection->publish(
        $this->externalTopic,
        Message::make('order.created', ['sequence' => 'valid']),
        orderingKey: 'order:valid',
    );
    $validDelivery = $pullDelivery($validPublished->id);

    $settledCalled = false;
    /** @var list<Receipt> $settledReceipts */
    $settledReceipts = [];
    $settlementFailure = null;
    $driver->acknowledgeBatch(
        [$staleDelivery->receipt, $validDelivery->receipt],
        static function (array $confirmed, ?Throwable $failure) use (
            &$settledCalled,
            &$settledReceipts,
            &$settlementFailure,
        ): void {
            $settledCalled = true;
            $settledReceipts = $confirmed;
            $settlementFailure = $failure;
        },
    );
    $this->runExternalOperationWithin(90, static function () use ($driver, &$settledCalled): void {
        while (! $settledCalled) {
            $driver->waitForConsumerIo();
        }
    });

    // --- Assert ---
    expect($redeliveredStale->receipt->ackId)->not->toBe($staleDelivery->receipt->ackId);
    expect($settledReceipts)->toBe([$validDelivery->receipt]);
    expect($settlementFailure)->toBeInstanceOf(ApiException::class);
    expect($settlementFailure->getCode())->toBe(Code::INVALID_ARGUMENT);
    expect($settlementFailure->getReason())->toBe('EXACTLY_ONCE_ACKID_FAILURE');

    $metadata = $settlementFailure->getErrorInfoMetadata();
    expect($metadata)->toHaveKey($staleDelivery->receipt->ackId);
    expect($metadata[$staleDelivery->receipt->ackId])->toStartWith('PERMANENT_FAILURE_');
});
