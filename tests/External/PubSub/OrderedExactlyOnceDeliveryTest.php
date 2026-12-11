<?php

declare(strict_types=1);

use Google\ApiCore\ApiException;
use Google\Rpc\Code;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Queue\Events\JobQueued;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Event;
use Spoolrail\Spoolrail\Contracts\CanBatchSettlement;
use Spoolrail\Spoolrail\Contracts\CanWaitForConsumerIo;
use Spoolrail\Spoolrail\Delivery;
use Spoolrail\Spoolrail\Enums\ConsumptionFailure;
use Spoolrail\Spoolrail\Exceptions\ConsumptionException;
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\Jobs\HandleMessageJob;
use Spoolrail\Spoolrail\Message;
use Spoolrail\Spoolrail\PubSub\Receipt;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionConsumer;
use Spoolrail\Spoolrail\Tests\Concerns\InteractsWithDatabaseQueue;
use Spoolrail\Spoolrail\Tests\Concerns\InteractsWithExternalPubSub;
use Spoolrail\Spoolrail\Tests\Fixtures\RecordingMessageHandler;

uses(InteractsWithDatabaseQueue::class, InteractsWithExternalPubSub::class);

test('hands off ordered deliveries through exactly-once settlement', function (): void {
    // --- Arrange ---
    Spoolrail::subscribe(
        $this->externalTopic,
        $this->externalSubscription,
        RecordingMessageHandler::class,
    )->onConnection('pubsub');

    // --- Act ---
    $sync = $this->artisan('spoolrail:ensure-topology')->run();
    $connection = Spoolrail::connection('pubsub');
    $first = $connection->publish(
        $this->externalTopic,
        Message::make('order.created', ['sequence' => 'first']),
        orderingKey: 'order:42',
    );
    $second = $connection->publish(
        $this->externalTopic,
        Message::make('order.created', ['sequence' => 'second']),
        orderingKey: 'order:42',
    );
    $subscription = $this->externalPubSubSubscription();
    $subscriptionInfo = $subscription->info();
    $failures = [];
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldReceive('report')->andReturnUsing(
        static function (Throwable $exception) use (&$failures): void {
            $failures[] = $exception;
        },
    );
    app()->instance(ExceptionHandler::class, $exceptions);
    $consumer = app(SubscriptionConsumer::class);
    $queuedJobs = [];
    Event::listen(JobQueued::class, static function (JobQueued $event) use ($consumer, &$queuedJobs): void {
        $queuedJobs[] = $event->job;

        if (count($queuedJobs) === 2) {
            $consumer->stop();
        }
    });
    $this->runExternalOperationWithin(90, function () use ($consumer): void {
        $consumer->consume([$this->externalSubscription]);
    });

    // --- Assert ---
    expect($sync)->toBe(0);
    expect($subscriptionInfo)->toMatchArray([
        'enableMessageOrdering' => true,
        'enableExactlyOnceDelivery' => true,
    ]);
    expect($failures)->toBe([]);
    expect(DB::connection('testing')->table('jobs')->count())->toBe(2);
    expect(array_map(
        static fn (mixed $job): ?string => $job instanceof HandleMessageJob
            ? $job->message->id
            : null,
        $queuedJobs,
    ))->toBe([$first->id, $second->id]);
});

test('settles valid deliveries while surfacing live exactly-once partial acknowledgment failures', function (): void {
    // --- Arrange ---
    Spoolrail::subscribe(
        $this->externalTopic,
        $this->externalSubscription,
        RecordingMessageHandler::class,
    )->onConnection('pubsub');
    $this->artisan('spoolrail:ensure-topology')->run();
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
        $staleDelivery,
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
        $redeliveredStale,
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
    /** @var list<Delivery<Receipt>> $settledDeliveries */
    $settledDeliveries = [];
    $settlementFailure = null;
    $driver->acknowledgeBatch(
        [$staleDelivery, $validDelivery],
        static function (array $confirmed, ?Throwable $failure) use (
            &$settledCalled,
            &$settledDeliveries,
            &$settlementFailure,
        ): void {
            $settledCalled = true;
            $settledDeliveries = $confirmed;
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
    expect($settledDeliveries)->toBe([$validDelivery]);
    expect($settlementFailure)->toBeInstanceOf(ConsumptionException::class);
    expect($settlementFailure->failure)->toBe(ConsumptionFailure::SettlementFailed);

    $apiException = $settlementFailure->getPrevious();
    expect($apiException)->toBeInstanceOf(ApiException::class);
    expect($apiException->getCode())->toBe(Code::INVALID_ARGUMENT);
    expect($apiException->getReason())->toBe('EXACTLY_ONCE_ACKID_FAILURE');

    $metadata = $apiException->getErrorInfoMetadata();
    expect($metadata)->toHaveKey($staleDelivery->receipt->ackId);
    expect($metadata[$staleDelivery->receipt->ackId])->toStartWith('PERMANENT_FAILURE_');
});
