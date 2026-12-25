<?php

declare(strict_types=1);

use Carbon\CarbonImmutable;
use Illuminate\Queue\Events\JobProcessed;
use Illuminate\Support\Facades\Event;
use Spoolrail\Spoolrail\Connection;
use Spoolrail\Spoolrail\Contracts\CanBatchSettlement;
use Spoolrail\Spoolrail\Contracts\CanWaitForConsumerIo;
use Spoolrail\Spoolrail\Delivery;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\Message;
use Spoolrail\Spoolrail\MessageEnvelope;
use Spoolrail\Spoolrail\SnsSqs\Receipt;
use Spoolrail\Spoolrail\SpoolrailManager;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionConsumer;
use Spoolrail\Spoolrail\Tests\Concerns\InteractsWithDatabaseQueue;
use Spoolrail\Spoolrail\Tests\Concerns\InteractsWithExternalSnsSqs;
use Spoolrail\Spoolrail\Tests\Concerns\RecordsConsumerFailures;
use Spoolrail\Spoolrail\Tests\Fixtures\RecordingMessageHandler;

uses(
    InteractsWithDatabaseQueue::class,
    InteractsWithExternalSnsSqs::class,
    RecordsConsumerFailures::class,
);

test('preserves FIFO order while suppressing a repeated publication at the broker', function (): void {
    // --- Arrange ---
    Spoolrail::subscribe(
        $this->externalTopic,
        $this->externalSubscription,
        RecordingMessageHandler::class,
    )->onConnection('snssqs');
    $firstMessage = Message::make('order.created', ['sequence' => 'first']);
    $secondMessage = Message::make('order.created', ['sequence' => 'second']);

    // --- Act ---
    $sync = $this->artisan('spoolrail:ensure-topology')->run();
    $connection = Spoolrail::connection('snssqs');
    $first = $connection->publish(
        $this->externalTopic,
        $firstMessage,
        ['correlation-id' => 'A-42'],
        orderingKey: 'order:42',
    );
    $connection->publish(
        $this->externalTopic,
        $firstMessage,
        ['correlation-id' => 'A-42'],
        orderingKey: 'order:42',
    );
    $second = $connection->publish(
        $this->externalTopic,
        $secondMessage,
        orderingKey: 'order:42',
    );
    $topicAttributes = $this->externalSnsTopicAttributes();
    $queueAttributes = $this->externalSqsQueueAttributes();
    $driver = $connection->consumerDriver();

    expect($driver)->toBeInstanceOf(CanWaitForConsumerIo::class);

    /** @var list<Delivery<Receipt>> $received */
    $received = [];
    $this->runExternalOperationWithin(90, function () use ($driver, &$received): void {
        while (count($received) < 2) {
            $batch = null;
            $driver->receive($this->externalSubscription, static function (array $deliveries) use (&$batch): void {
                $batch = $deliveries;
            }, static function (Throwable $exception): never {
                throw $exception;
            });

            while ($batch === null) {
                $driver->waitForConsumerIo();
            }

            foreach ($batch as $delivery) {
                $received[] = $delivery;
                $acked = false;
                $driver->acknowledge($delivery->receipt, static function () use (&$acked): void {
                    $acked = true;
                }, static function (Throwable $exception): never {
                    throw $exception;
                });

                while (! $acked) {
                    $driver->waitForConsumerIo();
                }
            }
        }
    });

    // One full 20-second long poll must return empty, proving no third duplicate exists.
    $emptyPoll = null;
    $this->runExternalOperationWithin(45, function () use ($driver, &$emptyPoll): void {
        $driver->receive($this->externalSubscription, static function (array $deliveries) use (&$emptyPoll): void {
            $emptyPoll = $deliveries;
        }, static function (Throwable $exception): never {
            throw $exception;
        });

        while ($emptyPoll === null) {
            $driver->waitForConsumerIo();
        }
    });

    // --- Assert ---
    expect($sync)->toBe(0);
    expect($topicAttributes)->toMatchArray([
        'FifoTopic' => 'true',
        'FifoThroughputScope' => 'MessageGroup',
    ]);
    expect($queueAttributes)->toMatchArray([
        'FifoQueue' => 'true',
        'DeduplicationScope' => 'messageGroup',
        'FifoThroughputLimit' => 'perMessageGroupId',
    ]);
    expect(array_map(
        static fn (Delivery $delivery): string => json_decode($delivery->body, true, flags: JSON_THROW_ON_ERROR)['id'],
        $received,
    ))->toBe([$first->id, $second->id]);
    expect($received[0]->headers)->toMatchArray(['correlation-id' => 'A-42']);
    expect($received[0]->orderingKey)->toBe('order:42');
    expect($received[0]->transportMessageId)->not->toBeEmpty();
    expect($received[0]->transportPublishedAt)->not->toBeNull();
    expect($emptyPoll)->toBe([]);
});

test('preserves default-group FIFO delivery ordering after releasing a message on handoff failure', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'sync');
    config()->set('spoolrail.connections.snssqs.visibility_timeout', 120);
    app(SpoolrailManager::class)->forgetConnection('snssqs');
    RecordingMessageHandler::reset();
    RecordingMessageHandler::$handlerFailuresRemaining = 1;

    Spoolrail::subscribe(
        $this->externalTopic,
        $this->externalSubscription,
        RecordingMessageHandler::class,
    )->onConnection('snssqs');
    $this->artisan('spoolrail:ensure-topology')->assertSuccessful();

    foreach (['first', 'second', 'third'] as $reference) {
        Spoolrail::connection('snssqs')->publish(
            $this->externalTopic,
            Message::make('order.created', ['reference' => $reference]),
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
    expect(RecordingMessageHandler::$attemptedMessages[0]->transport?->orderingKey)->toBe('spoolrail');
    expect(RecordingMessageHandler::$attemptedMessages[0]->transport?->redelivered)->toBeFalse();
    expect(RecordingMessageHandler::$attemptedMessages[1]->transport?->redelivered)->toBeTrue();
    expect($this->consumerFailures)->toHaveCount(1);
    expect($this->consumerFailures[0])->toBeInstanceOf(ConsumerException::class);
});

test('releases and settles multi-message SQS batches while surfacing live partial acknowledgment failures', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.snssqs.visibility_timeout', 120);
    app(SpoolrailManager::class)->forgetConnection('snssqs');

    Spoolrail::subscribe(
        $this->externalTopic,
        $this->externalSubscription,
        RecordingMessageHandler::class,
    )->onConnection('snssqs');
    $this->artisan('spoolrail:ensure-topology')->assertSuccessful();
    $connection = Spoolrail::connection('snssqs');

    foreach (range(1, 6) as $index) {
        $connection->publish(
            $this->externalTopic,
            Message::make('order.created', ['sequence' => $index]),
            orderingKey: "group:$index",
        );
    }

    $driver = $connection->consumerDriver();

    expect($driver)->toBeInstanceOf(CanBatchSettlement::class);
    expect($driver)->toBeInstanceOf(CanWaitForConsumerIo::class);

    // --- Act: pull a multi-message batch and exercise releaseBatch ---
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

    // --- Act: pull a multi-message batch and exercise partial failure in acknowledgeBatch ---
    $secondBatch = $pullBatch(2);
    $validReceipts = array_column($secondBatch, 'receipt');
    $invalidReceipt = new Receipt($validReceipts[0]->queueUrl, 'invalid-receipt-handle');
    $settledCalled = false;
    /** @var list<Receipt> $settledReceipts */
    $settledReceipts = [];
    $settlementFailure = null;
    $driver->acknowledgeBatch(
        [$invalidReceipt, ...$validReceipts],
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
    expect(count($releasedReceipts))->toBeGreaterThanOrEqual(2);
    expect(count($validReceipts))->toBeGreaterThanOrEqual(2);
    expect($settledReceipts)->toBe($validReceipts);
    expect($settlementFailure)->toBeInstanceOf(UnexpectedValueException::class);
    expect($settlementFailure->getMessage())->toContain('SQS DeleteMessageBatch failed with [ReceiptHandleIsInvalid]');
});

test('delivers a maximum 262144-byte publication with 10 headers including multi-byte UTF-8 across live AWS SNS to SQS', function (): void {
    // --- Arrange ---
    Spoolrail::subscribe($this->externalTopic, $this->externalSubscription, RecordingMessageHandler::class)
        ->onConnection('snssqs');
    $this->artisan('spoolrail:ensure-topology')->assertSuccessful();
    $connection = Spoolrail::connection('snssqs');
    $driver = $connection->consumerDriver();

    expect($driver)->toBeInstanceOf(CanWaitForConsumerIo::class);

    $headers = ['greeting' => 'Привіт'];

    foreach (range(1, 9) as $index) {
        $headers["header-$index"] = str_repeat('v', 20);
    }

    $headerBytes = 0;

    foreach ($headers as $key => $value) {
        $headerBytes += strlen($key) + strlen($value) + 6;
    }

    $emptyEnvelopeBytes = strlen((new MessageEnvelope)->encode(
        Message::make('order.created', ['blob' => ''])->withPublishedAt(CarbonImmutable::now('UTC')),
    ));
    $blob = str_repeat('a', Connection::MAX_PUBLICATION_BYTES - $emptyEnvelopeBytes - $headerBytes);

    // --- Act ---
    $published = $connection->publish(
        $this->externalTopic,
        Message::make('order.created', ['blob' => $blob]),
        $headers,
        orderingKey: 'order:max',
    );

    /** @var Delivery<Receipt>|null $delivery */
    $delivery = null;
    $this->runExternalOperationWithin(45, function () use ($driver, &$delivery): void {
        $receiving = false;

        while (! $delivery instanceof Delivery) {
            if (! $receiving) {
                $receiving = true;
                $driver->receive($this->externalSubscription, static function (array $deliveries) use (&$delivery, &$receiving): void {
                    $delivery = $deliveries[0] ?? null;
                    $receiving = false;
                }, static function (Throwable $exception): never {
                    throw $exception;
                });
            }

            $driver->waitForConsumerIo();
        }
    });

    $acked = false;
    $driver->acknowledge($delivery->receipt, static function () use (&$acked): void {
        $acked = true;
    }, static function (Throwable $exception): never {
        throw $exception;
    });
    $this->runExternalOperationWithin(30, static function () use ($driver, &$acked): void {
        while (! $acked) {
            $driver->waitForConsumerIo();
        }
    });

    // --- Assert ---
    $decoded = (new MessageEnvelope)->decode($delivery->body);

    expect($decoded->id)->toBe($published->id);
    expect($decoded->payload['blob'])->toBe($blob);
    expect($delivery->headers)->toMatchArray($headers);
    expect($delivery->headers['greeting'])->toBe('Привіт');
});
