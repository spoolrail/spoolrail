<?php

declare(strict_types=1);

use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Queue\Events\JobProcessed;
use Illuminate\Support\Facades\Event;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\Message;
use Spoolrail\Spoolrail\RabbitMq\ResourceName as RabbitMqResourceName;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionConsumer;
use Spoolrail\Spoolrail\Tests\Concerns\InteractsWithPubSub;
use Spoolrail\Spoolrail\Tests\Concerns\InteractsWithRabbitMq;
use Spoolrail\Spoolrail\Tests\Concerns\InteractsWithSnsSqs;
use Spoolrail\Spoolrail\Tests\Concerns\RecordsConsumerFailures;
use Spoolrail\Spoolrail\Tests\Fixtures\RecordingMessageHandler;
use Spoolrail\Spoolrail\Topology\OwnershipPrefix;

uses(
    InteractsWithRabbitMq::class,
    InteractsWithSnsSqs::class,
    InteractsWithPubSub::class,
    RecordsConsumerFailures::class,
);

dataset('managed drivers', [
    'RabbitMQ' => ['rabbitmq'],
    'AWS' => ['snssqs'],
    'Google Pub/Sub' => ['pubsub'],
]);

test('fails consumer preflight before entering the consume loop when the ownership prefix is missing or invalid', function (
    string $connection,
    ?string $prefix,
    string $expectedError,
): void {
    // --- Arrange ---
    config()->set('spoolrail.prefix', $prefix);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection($connection);
    $consumer = app(SubscriptionConsumer::class);

    // --- Act / Assert ---
    expect(fn () => $consumer->ensureCanConsume(['warehouse-orders']))
        ->toThrow(ConfigurationException::class, $expectedError);
    expect(fn () => $consumer->consume(['warehouse-orders']))
        ->toThrow(ConfigurationException::class, $expectedError);
    expect($this->consumerFailures)->toBe([]);
})->with('managed drivers')->with([
    'missing' => [
        null,
        'Spoolrail ownership prefix is required for receive-side operations.',
    ],
    'invalid' => [
        'billing--v2',
        'Spoolrail ownership prefix must contain at most 23 ASCII characters',
    ],
]);

test('isolates a missing queue or subscription while a sibling lane continues consuming', function (string $connection): void {
    // --- Arrange ---
    config()->set('queue.default', 'sync');
    RecordingMessageHandler::reset();
    Spoolrail::subscribe('orders', 'missing-orders', RecordingMessageHandler::class)
        ->onConnection($connection);
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection($connection);
    $this->artisan('spoolrail:ensure-topology')->assertSuccessful();

    match ($connection) {
        'rabbitmq' => $this->deleteRabbitMqQueue(
            RabbitMqResourceName::queue(app(OwnershipPrefix::class)->current(), 'missing-orders'),
        ),
        'snssqs' => $this->deleteSqsQueue('missing-orders'),
        'pubsub' => $this->pubSubSubscription('missing-orders')->delete(),
    };

    $consumer = null;
    $secondPublished = false;
    $advance = function () use ($connection, &$consumer, &$secondPublished): void {
        if (! $secondPublished && $this->consumerFailures !== [] && RecordingMessageHandler::$messages !== []) {
            $secondPublished = true;
            Spoolrail::connection($connection)->publish(
                'orders',
                Message::make('order.created', ['reference' => 'second']),
            );

            return;
        }

        if (count(RecordingMessageHandler::$messages) === 2) {
            $consumer->stop();
        }
    };

    $exceptions = Mockery::mock(ExceptionHandler::class);
    $exceptions->expects('report')
        ->atLeast()
        ->once()
        ->andReturnUsing(
            function (Throwable $exception) use ($advance): void {
                $this->consumerFailures[] = $exception;
                $advance();
            },
        );
    app()->instance(ExceptionHandler::class, $exceptions);

    $consumer = app(SubscriptionConsumer::class);

    Event::listen(JobProcessed::class, $advance);

    Spoolrail::connection($connection)->publish(
        'orders',
        Message::make('order.created', ['reference' => 'first']),
    );

    // --- Act ---
    $consumer->consume(['missing-orders', 'warehouse-orders']);

    // --- Assert ---
    expect(array_map(
        static fn (Message $message): string => ($message->transport?->subscription ?? '').':'.($message->payload['reference'] ?? ''),
        RecordingMessageHandler::$messages,
    ))->toBe([
        'warehouse-orders:first',
        'warehouse-orders:second',
    ]);
    expect($this->consumerFailures)->not->toBeEmpty();

    foreach ($this->consumerFailures as $failure) {
        expect($failure)->toBeInstanceOf(ConsumerException::class);
        expect($failure->getMessage())->toContain('missing-orders');
    }
})->with('managed drivers');

test('preserves delivery ordering after releasing a message on handoff failure', function (string $connection): void {
    // --- Arrange ---
    config()->set('queue.default', 'sync');
    RecordingMessageHandler::reset();
    RecordingMessageHandler::$handlerFailuresRemaining = 1;
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection($connection);
    $this->artisan('spoolrail:ensure-topology')->assertSuccessful();

    foreach (['first', 'second', 'third'] as $reference) {
        Spoolrail::connection($connection)->publish(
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
    expect($this->consumerFailures)->toHaveCount(1);
    expect($this->consumerFailures[0])->toBeInstanceOf(ConsumerException::class);
})->with('managed drivers');
