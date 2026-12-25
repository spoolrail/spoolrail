<?php

declare(strict_types=1);

use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Queue\Events\JobProcessed;
use Illuminate\Queue\Events\JobQueued;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Event;
use PhpAmqpLib\Exception\AMQPBasicCancelException;
use PhpAmqpLib\Exception\AMQPProtocolChannelException;
use Spoolrail\Spoolrail\Delivery;
use Spoolrail\Spoolrail\Drivers\RabbitMqDriver;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Spoolrail\Spoolrail\Exceptions\InvalidMessageException;
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\Jobs\HandleMessageJob;
use Spoolrail\Spoolrail\Message;
use Spoolrail\Spoolrail\MessageEnvelope;
use Spoolrail\Spoolrail\RabbitMq\ResourceName;
use Spoolrail\Spoolrail\SpoolrailManager;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionConsumer;
use Spoolrail\Spoolrail\Tests\Concerns\InteractsWithDatabaseQueue;
use Spoolrail\Spoolrail\Tests\Concerns\InteractsWithRabbitMq;
use Spoolrail\Spoolrail\Tests\Concerns\RecordsConsumerFailures;
use Spoolrail\Spoolrail\Tests\Fixtures\RecordingMessageHandler;
use Spoolrail\Spoolrail\Topology\OwnershipPrefix;

uses(
    InteractsWithDatabaseQueue::class,
    InteractsWithRabbitMq::class,
    RecordsConsumerFailures::class,
);

test('processes two RabbitMQ subscriptions through the sync queue in one shared runtime', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'sync');
    RecordingMessageHandler::reset();
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('rabbitmq');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('rabbitmq');
    $this->artisan('spoolrail:ensure-topology')->run();
    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, static function () use ($consumer): void {
        if (RecordingMessageHandler::$messages !== []
            && count(RecordingMessageHandler::$messages) === 2) {
            $consumer->stop();
        }
    });
    Spoolrail::connection('rabbitmq')->publish(
        'orders',
        Message::make('order.created', ['reference' => 'A-42']),
    );

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    $subscriptions = array_map(
        static fn (Message $message): ?string => $message->transport?->subscription,
        RecordingMessageHandler::$messages,
    );
    sort($subscriptions);
    expect($this->consumerFailures)->toBe([]);
    expect($subscriptions)->toBe(['billing-orders', 'warehouse-orders']);
});

test('queues two RabbitMQ subscriptions through the database queue in one shared runtime', function (): void {
    // --- Arrange ---
    RecordingMessageHandler::reset();
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('rabbitmq');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('rabbitmq');
    $this->artisan('spoolrail:ensure-topology')->run();
    $consumer = app(SubscriptionConsumer::class);
    $queuedJobs = [];
    Event::listen(JobQueued::class, static function (JobQueued $event) use ($consumer, &$queuedJobs): void {
        $queuedJobs[] = $event->job;

        if (count($queuedJobs) === 2) {
            $consumer->stop();
        }
    });
    Spoolrail::connection('rabbitmq')->publish(
        'orders',
        Message::make('order.created', ['reference' => 'A-42']),
    );

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    $subscriptions = array_map(
        static fn (mixed $job): ?string => $job instanceof HandleMessageJob
            ? $job->message->transport?->subscription
            : null,
        $queuedJobs,
    );
    sort($subscriptions);
    expect($this->consumerFailures)->toBe([]);
    expect(DB::connection('testing')->table('jobs')->count())->toBe(2);
    expect($subscriptions)->toBe(['billing-orders', 'warehouse-orders']);
});

test('isolates a missing RabbitMQ queue from sibling subscriptions and recovers once the queue is created', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'sync');
    RecordingMessageHandler::reset();
    Spoolrail::subscribe('orders', 'missing-orders', RecordingMessageHandler::class)
        ->onConnection('rabbitmq');
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('rabbitmq');
    $this->artisan('spoolrail:ensure-topology')->run();
    $this->deleteRabbitMqQueue(
        ResourceName::queue(app(OwnershipPrefix::class)->current(), 'missing-orders'),
    );

    $consumer = app(SubscriptionConsumer::class);
    $recreated = false;
    Event::listen(JobProcessed::class, function () use ($consumer, &$recreated): void {
        if (! $recreated && count(RecordingMessageHandler::$messages) === 1) {
            $recreated = true;
            $this->artisan('spoolrail:ensure-topology')->run();
            Spoolrail::connection('rabbitmq')->publish(
                'orders',
                Message::make('order.created', ['reference' => 'second']),
            );

            return;
        }

        if (count(RecordingMessageHandler::$messages) === 3) {
            $consumer->stop();
        }
    });

    Spoolrail::connection('rabbitmq')->publish(
        'orders',
        Message::make('order.created', ['reference' => 'first']),
    );

    // --- Act ---
    $consumer->consume(['missing-orders', 'warehouse-orders']);

    // --- Assert ---
    $handled = array_map(
        static fn (Message $message): string => ($message->transport?->subscription ?? '').':'.($message->payload['reference'] ?? ''),
        RecordingMessageHandler::$messages,
    );
    sort($handled);
    expect($handled)->toBe([
        'missing-orders:second',
        'warehouse-orders:first',
        'warehouse-orders:second',
    ]);
    expect($this->consumerFailures)->toHaveCount(1);
    expect($this->consumerFailures[0])->toBeInstanceOf(ConsumerException::class);
    expect($this->consumerFailures[0]->getPrevious())->toBeInstanceOf(AMQPProtocolChannelException::class);
    expect($this->consumerFailures[0]->getPrevious()?->getCode())->toBe(404);
});

test('isolates a RabbitMQ queue deleted at runtime without stopping sibling subscriptions', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'sync');
    RecordingMessageHandler::reset();
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('rabbitmq');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('rabbitmq');
    $this->artisan('spoolrail:ensure-topology')->run();

    $billingQueue = ResourceName::queue(app(OwnershipPrefix::class)->current(), 'billing-orders');
    $secondPublished = false;
    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->shouldReceive('report')->andReturnUsing(
        function (Throwable $exception) use (&$secondPublished): void {
            $this->consumerFailures[] = $exception;

            if (! $secondPublished && $exception->getPrevious() instanceof AMQPBasicCancelException) {
                $secondPublished = true;
                Spoolrail::connection('rabbitmq')->publish(
                    'orders',
                    Message::make('order.created', ['reference' => 'second']),
                );
            }
        },
    );
    app()->instance(ExceptionHandler::class, $exceptions);

    $consumer = app(SubscriptionConsumer::class);
    $deleted = false;
    Event::listen(JobProcessed::class, function () use ($consumer, $billingQueue, &$deleted): void {
        if (! $deleted && count(RecordingMessageHandler::$messages) === 2) {
            $deleted = true;
            $this->deleteRabbitMqQueue($billingQueue);

            return;
        }

        if (count(RecordingMessageHandler::$messages) === 3) {
            $consumer->stop();
        }
    });

    Spoolrail::connection('rabbitmq')->publish(
        'orders',
        Message::make('order.created', ['reference' => 'first']),
    );

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    $handled = array_map(
        static fn (Message $message): string => ($message->transport?->subscription ?? '').':'.($message->payload['reference'] ?? ''),
        RecordingMessageHandler::$messages,
    );
    sort($handled);
    expect($handled)->toBe([
        'billing-orders:first',
        'warehouse-orders:first',
        'warehouse-orders:second',
    ]);
    expect($this->consumerFailures)->not->toBeEmpty();
    expect($this->consumerFailures[0])->toBeInstanceOf(ConsumerException::class);
    expect($this->consumerFailures[0]->getPrevious())->toBeInstanceOf(AMQPBasicCancelException::class);
});

test('preserves strict message order after a handoff failure under default prefetch without disturbing sibling subscriptions', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'sync');
    RecordingMessageHandler::reset();
    RecordingMessageHandler::$handlerFailuresRemaining = 1;
    RecordingMessageHandler::$failSubscription = 'warehouse-orders';
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('rabbitmq');
    Spoolrail::subscribe('orders', 'billing-orders', RecordingMessageHandler::class)
        ->onConnection('rabbitmq');
    $this->artisan('spoolrail:ensure-topology')->run();

    foreach (['first', 'second', 'third'] as $reference) {
        Spoolrail::connection('rabbitmq')->publish(
            'orders',
            Message::make('order.created', ['reference' => $reference]),
        );
    }

    $consumer = app(SubscriptionConsumer::class);
    Event::listen(JobProcessed::class, static function () use ($consumer): void {
        if (count(RecordingMessageHandler::$messages) === 6) {
            $consumer->stop();
        }
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders', 'billing-orders']);

    // --- Assert ---
    $warehouseAttempted = array_values(array_filter(
        RecordingMessageHandler::$attemptedMessages,
        static fn (Message $message): bool => $message->transport?->subscription === 'warehouse-orders',
    ));
    $warehouseHandled = array_values(array_filter(
        RecordingMessageHandler::$messages,
        static fn (Message $message): bool => $message->transport?->subscription === 'warehouse-orders',
    ));
    $billingHandled = array_values(array_filter(
        RecordingMessageHandler::$messages,
        static fn (Message $message): bool => $message->transport?->subscription === 'billing-orders',
    ));

    expect(array_map(
        static fn (Message $message): mixed => $message->payload['reference'] ?? null,
        $warehouseAttempted,
    ))->toBe(['first', 'first', 'second', 'third']);
    expect(array_map(
        static fn (Message $message): mixed => $message->payload['reference'] ?? null,
        $warehouseHandled,
    ))->toBe(['first', 'second', 'third']);
    expect($warehouseHandled[0]->transport?->redelivered)->toBeTrue();
    expect(array_map(
        static fn (Message $message): mixed => $message->payload['reference'] ?? null,
        $billingHandled,
    ))->toBe(['first', 'second', 'third']);
    expect(array_map(
        static fn (Message $message): ?bool => $message->transport?->redelivered,
        $billingHandled,
    ))->toBe([false, false, false]);
});

test('keeps a second RabbitMQ consumer on standby until the active consumer disconnects', function (string $queueType): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.rabbitmq.prefetch', 1);

    if ($queueType === 'quorum') {
        $this->defaultToQuorumQueues();
    }

    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('rabbitmq');
    $this->artisan('spoolrail:ensure-topology')->run();

    foreach (['first', 'second'] as $reference) {
        Spoolrail::connection('rabbitmq')->publish(
            'orders',
            Message::make('order.created', ['reference' => $reference]),
        );
    }

    $receive = static function (RabbitMqDriver $driver): array {
        $received = null;
        $driver->receive(
            'warehouse-orders',
            static function (array $deliveries) use (&$received): void {
                $received = $deliveries;
            },
            static fn (Throwable $exception): never => throw $exception,
        );

        while ($received === null) {
            $driver->waitForConsumerIo();
        }

        return array_map(
            static fn (Delivery $delivery): mixed => (new MessageEnvelope)->decode($delivery->body)->payload['reference'],
            $received,
        );
    };
    $activeConsumer = app()->build(SpoolrailManager::class)->connection('rabbitmq')->consumerDriver();
    $standbyConsumer = app()->build(SpoolrailManager::class)->connection('rabbitmq')->consumerDriver();

    // --- Act ---
    $receivedByActive = $receive($activeConsumer);
    $receivedByStandby = $receive($standbyConsumer);
    $activeConsumer->close();
    $receivedAfterTakeover = $receive($standbyConsumer);
    $standbyConsumer->close();

    // --- Assert ---
    expect($receivedByActive)->toBe(['first']);
    expect($receivedByStandby)->toBe([]);
    expect($receivedAfterTakeover)->toBe(['first']);
})->with(['classic', 'quorum']);

test('preserves strict message order on quorum queues after a handoff failure under default prefetch', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'sync');
    $this->defaultToQuorumQueues();
    RecordingMessageHandler::reset();
    RecordingMessageHandler::$handlerFailuresRemaining = 1;
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('rabbitmq');
    $this->artisan('spoolrail:ensure-topology')->run();

    $queue = ResourceName::queue(app(OwnershipPrefix::class)->current(), 'warehouse-orders');
    expect($this->rabbitMqQueue($queue)['type'] ?? null)->toBe('quorum');

    foreach (['first', 'second', 'third'] as $reference) {
        Spoolrail::connection('rabbitmq')->publish(
            'orders',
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
    $consumer->consume(['warehouse-orders']);

    // --- Assert ---
    expect(array_map(
        static fn (Message $message): mixed => $message->payload['reference'] ?? null,
        RecordingMessageHandler::$attemptedMessages,
    ))->toBe(['first', 'first', 'second', 'third']);
    expect(array_map(
        static fn (Message $message): mixed => $message->payload['reference'] ?? null,
        RecordingMessageHandler::$messages,
    ))->toBe(['first', 'second', 'third']);
    expect(RecordingMessageHandler::$messages[0]->transport?->redelivered)->toBeTrue();
});

test('keeps a retryable invalid envelope blocking subsequent prefetched messages in order', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'sync');
    RecordingMessageHandler::reset();
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('rabbitmq');
    $this->artisan('spoolrail:ensure-topology')->run();

    $this->publishRawRabbitMqMessage('orders', '{"invalid":true}');

    foreach (['second', 'third'] as $reference) {
        Spoolrail::connection('rabbitmq')->publish(
            'orders',
            Message::make('order.created', ['reference' => $reference]),
        );
    }

    $consumer = app(SubscriptionConsumer::class);
    $invalidAttempts = 0;
    Spoolrail::discardInvalidMessagesWhen(static function () use ($consumer, &$invalidAttempts): bool {
        $invalidAttempts++;

        if ($invalidAttempts === 2) {
            $consumer->stop();
        }

        return false;
    });

    // --- Act ---
    $consumer->consume(['warehouse-orders']);

    // --- Assert ---
    $queue = ResourceName::queue(app(OwnershipPrefix::class)->current(), 'warehouse-orders');
    $remaining = $this->drainRabbitMqDeliveries($queue, 5);
    $remainingPayloads = array_map(
        static fn (array $delivery): mixed => json_decode((string) $delivery['payload'], true)['payload']['reference']
            ?? $delivery['payload'],
        $remaining,
    );
    expect($invalidAttempts)->toBe(2);
    expect(RecordingMessageHandler::$messages)->toBe([]);
    expect($this->consumerFailures)->not->toBeEmpty();
    expect($this->consumerFailures[0]->getPrevious())->toBeInstanceOf(InvalidMessageException::class);
    expect($remainingPayloads)->toBe(['{"invalid":true}', 'second', 'third']);
});
