<?php

declare(strict_types=1);

use Illuminate\Console\Command;
use Illuminate\Queue\Events\JobFailed;
use Illuminate\Queue\ManuallyFailedException;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Event;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\Message;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionRegistry;
use Spoolrail\Spoolrail\Tests\Concerns\InteractsWithDatabaseQueue;
use Spoolrail\Spoolrail\Tests\Fixtures\RecordingMessageHandler;

uses(InteractsWithDatabaseQueue::class);

beforeEach(function (): void {
    RecordingMessageHandler::reset();
});

test('rejects a queued-message drain name as an active subscription', function (): void {
    Spoolrail::subscribe('orders', 'warehouse-order-processing-v2', RecordingMessageHandler::class)
        ->drainMessagesQueuedFor('warehouse-order-processing');

    $exitCode = $this->artisan('spoolrail warehouse-order-processing')
        ->expectsOutputToContain('Subscription [warehouse-order-processing] has not been registered.')
        ->run();

    expect($exitCode)->toBe(Command::FAILURE);
});

test('rejects an unknown subscription', function (): void {
    $exitCode = $this->artisan('spoolrail missing-subscription')
        ->expectsOutputToContain('Subscription [missing-subscription] has not been registered.')
        ->run();

    expect($exitCode)->toBe(Command::FAILURE);
});

test('uses the subscription Laravel Queue connection and queue overrides', function (): void {
    // --- Arrange ---
    Spoolrail::subscribe('orders', 'priority-orders', RecordingMessageHandler::class)
        ->onQueueConnection('database')
        ->onQueue('courier-broker');
    Spoolrail::publish('orders', Message::make('order.created', []));

    // --- Act ---
    $this->artisan('spoolrail priority-orders')->run();

    // --- Assert ---
    expect(DB::connection('testing')->table('jobs')->pluck('queue')->all())
        ->toBe(['courier-broker']);
});

test('uses the application default Laravel Queue connection when the subscription does not override it', function (): void {
    // --- Arrange ---
    Spoolrail::subscribe('orders', 'default-queue-orders', RecordingMessageHandler::class);
    Spoolrail::publish('orders', Message::make('order.created', []));

    // --- Act ---
    $this->artisan('spoolrail default-queue-orders')->run();

    // --- Assert ---
    expect(DB::connection('testing')->table('jobs')->pluck('queue')->all())
        ->toBe(['default']);
    expect(RecordingMessageHandler::$messages)->toBe([]);
});

test('preserves a non-v7 message identity and timestamp through a deduplicated handoff', function (): void {
    // --- Arrange ---
    Spoolrail::subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class)
        ->onQueueConnection('database');

    $id = 'f81d4fae-7dec-4a0d-a765-00a0c91e6bf6';
    $body = json_encode([
        'id' => $id,
        'type' => 'order.created',
        'payload' => ['order_id' => 42],
        'published_at' => '2026-07-15T17:23:08.417123+03:00',
    ], JSON_THROW_ON_ERROR);
    $driver = Spoolrail::connection()->consumerDriver();
    $driver->publish('orders', $body, []);
    $driver->publish('orders', $body, []);

    // --- Act ---
    $this->artisan('spoolrail warehouse-order-processing')->run();

    $queuedJobs = DB::connection('testing')->table('jobs')->count();
    $this->artisan('queue:work database --once --sleep=0')->run();

    // --- Assert ---
    expect($queuedJobs)->toBe(1);
    expect(RecordingMessageHandler::$messages[0]->id)->toBe($id);
    expect(RecordingMessageHandler::$messages[0]->publishedAt?->format('Y-m-d\TH:i:s.u\Z'))
        ->toBe('2026-07-15T14:23:08.417123Z');
});

test('queues the same message once for each subscription', function (): void {
    // --- Arrange ---
    Spoolrail::subscribe('orders', 'warehouse-order-processing', RecordingMessageHandler::class)
        ->onQueueConnection('database');
    Spoolrail::subscribe('orders', 'billing-order-processing', RecordingMessageHandler::class)
        ->onQueueConnection('database');

    Spoolrail::publish('orders', Message::make('order.created', []));

    // --- Act ---
    $this->artisan('spoolrail warehouse-order-processing')->run();
    $this->artisan('spoolrail billing-order-processing')->run();

    // --- Assert ---
    expect(DB::connection('testing')->table('jobs')->count())->toBe(2);
});

test('rejects an open transaction on the database Queue connection without losing the delivery', function (string $transactionApi): void {
    // --- Arrange ---
    Spoolrail::subscribe('orders', 'transaction-orders', RecordingMessageHandler::class)
        ->onQueueConnection('database');
    Spoolrail::publish('orders', Message::make('order.created', []));

    $database = DB::connection('testing');
    $pdo = $database->getPdo();

    if ($transactionApi === 'laravel') {
        $database->beginTransaction();
    } else {
        $pdo->beginTransaction();
    }

    // --- Act ---
    try {
        $exitCode = $this->artisan('spoolrail transaction-orders')
            ->expectsOutputToContain(
                "Laravel's database Queue cannot accept a Spoolrail handoff while its connection has an open transaction. Commit or roll back that transaction before consuming, or use another Queue connection.",
            )
            ->run();

        $queuedBeforeRollback = $database->table('jobs')->count();
    } finally {
        if ($transactionApi === 'laravel') {
            $database->rollBack();
        } else {
            $pdo->rollBack();
        }
    }

    $afterRollback = $this->artisan('spoolrail transaction-orders')->run();

    // --- Assert ---
    expect($exitCode)->toBe(Command::FAILURE);
    expect($afterRollback)->toBe(Command::SUCCESS);
    expect($queuedBeforeRollback)->toBe(0);
    expect($database->table('jobs')->pluck('queue')->all())->toBe(['default']);
})->with([
    'Laravel connection API' => 'laravel',
    'direct PDO API' => 'pdo',
]);

test('uses a database Queue while an unrelated database connection has an open transaction', function (): void {
    // --- Arrange ---
    config()->set('database.connections.unrelated', [
        'driver' => 'sqlite',
        'database' => ':memory:',
        'prefix' => '',
    ]);
    Spoolrail::subscribe('orders', 'independent-transaction-orders', RecordingMessageHandler::class)
        ->onQueueConnection('database');
    Spoolrail::publish('orders', Message::make('order.created', []));

    $unrelated = DB::connection('unrelated');
    $unrelated->beginTransaction();

    // --- Act ---
    try {
        $this->artisan('spoolrail independent-transaction-orders')->run();
    } finally {
        $unrelated->rollBack();
    }

    // --- Assert ---
    expect(DB::connection('testing')->table('jobs')->pluck('queue')->all())
        ->toBe(['default']);
});

test('invokes the failure callback once after Laravel exhausts asynchronous attempts without redelivering the source', function (): void {
    // --- Arrange ---
    config()->set('queue.failed.driver', 'null');

    $failedJobs = [];
    Event::listen(JobFailed::class, function (JobFailed $event) use (&$failedJobs): void {
        $failedJobs[] = $event;
    });

    RecordingMessageHandler::$handlerFailuresRemaining = 4;

    Spoolrail::subscribe('orders', 'worker-failure', RecordingMessageHandler::class)
        ->onQueueConnection('database');
    Spoolrail::publish('orders', Message::make('order.created', []));

    // --- Act ---
    $this->artisan('spoolrail worker-failure')->run();

    foreach (range(1, 4) as $_) {
        $this->artisan('queue:work database --once --sleep=0')->run();
    }

    $this->artisan('spoolrail worker-failure')->run();

    // --- Assert ---
    expect($failedJobs)->toHaveCount(1);
    expect(RecordingMessageHandler::$attempts)->toBe(4);
    expect(RecordingMessageHandler::$failedMessages)->toHaveCount(1);
    expect(RecordingMessageHandler::$failedMessages[0]->id)
        ->toBe(RecordingMessageHandler::$attemptedMessages[0]->id);
    expect(RecordingMessageHandler::$failureCauses[0]?->getMessage())->toBe('Handler failed.');
    expect(array_map(
        static fn (Message $message): mixed => $message->transport,
        RecordingMessageHandler::$attemptedMessages,
    ))->each->toEqual(RecordingMessageHandler::$attemptedMessages[0]->transport);
    expect(DB::connection('testing')->table('jobs')->count())->toBe(0);
});

test('isolates sync handoff failures and redelivers until Queue accepts the delivery', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'sync');

    RecordingMessageHandler::$handlerFailuresRemaining = 2;

    Spoolrail::subscribe('orders', 'sync-failure', RecordingMessageHandler::class);
    $published = Spoolrail::publish('orders', Message::make('order.created', []));

    // --- Act ---
    $this->artisan('spoolrail sync-failure')->run();

    // --- Assert ---
    expect(RecordingMessageHandler::$attempts)->toBe(3);
    expect(RecordingMessageHandler::$failedMessages)->toHaveCount(2);
    expect(RecordingMessageHandler::$failedMessages[0]->id)->toBe($published->id);
    expect(RecordingMessageHandler::$failedMessages[1]->id)->toBe($published->id);
    expect(RecordingMessageHandler::$messages[0]->id)->toBe($published->id);
    expect(RecordingMessageHandler::$attemptedMessages[0]->id)->toBe($published->id);
    expect(RecordingMessageHandler::$attemptedMessages[1]->id)->toBe($published->id);
    expect(RecordingMessageHandler::$attemptedMessages[0]->transport)
        ->not->toBe(RecordingMessageHandler::$attemptedMessages[1]->transport);
    expect(RecordingMessageHandler::$attemptedMessages[0]->transport?->redelivered)->toBeFalse();
    expect(RecordingMessageHandler::$attemptedMessages[1]->transport?->redelivered)->toBeTrue();
});

test('passes a null cause to the handler when middleware fails a job without an exception', function (): void {
    // --- Arrange ---
    config()->set('queue.failed.driver', 'null');

    $failedJobs = [];
    Event::listen(JobFailed::class, function (JobFailed $event) use (&$failedJobs): void {
        $failedJobs[] = $event;
    });

    RecordingMessageHandler::$failWithoutException = true;

    Spoolrail::subscribe('orders', 'manual-failure', RecordingMessageHandler::class)
        ->onQueueConnection('database');
    $published = Spoolrail::publish('orders', Message::make('order.created', []));

    // --- Act ---
    $this->artisan('spoolrail manual-failure')->run();
    $this->artisan('queue:work database --once --sleep=0')->run();

    // --- Assert ---
    expect(RecordingMessageHandler::$attempts)->toBe(0);
    expect(RecordingMessageHandler::$failedMessages)->toHaveCount(1);
    expect(RecordingMessageHandler::$failedMessages[0]->id)->toBe($published->id);
    expect(RecordingMessageHandler::$failureCauses)->toBe([null]);
    expect($failedJobs)->toHaveCount(1);
    expect($failedJobs[0]->exception)->toBeInstanceOf(ManuallyFailedException::class);
});

test('preserves the original Laravel failure when the queued subscription no longer resolves', function (): void {
    // --- Arrange ---
    config()->set('queue.failed.driver', 'null');

    $failedJobs = [];
    Event::listen(JobFailed::class, function (JobFailed $event) use (&$failedJobs): void {
        $failedJobs[] = $event;
    });

    Spoolrail::subscribe('orders', 'removed-subscription', RecordingMessageHandler::class)
        ->onQueueConnection('database');
    Spoolrail::publish('orders', Message::make('order.created', []));
    $this->artisan('spoolrail removed-subscription')->run();

    app()->instance(SubscriptionRegistry::class, new SubscriptionRegistry);

    // --- Act ---
    foreach (range(1, 4) as $_) {
        $this->artisan('queue:work database --once --sleep=0')->run();
    }

    // --- Assert ---
    expect($failedJobs)->toHaveCount(1);
    expect($failedJobs[0]->exception)->toBeInstanceOf(ConfigurationException::class);
    expect(RecordingMessageHandler::$failedMessages)->toBe([]);
});

test('isolates failure callback exceptions after Laravel reports the original failure', function (): void {
    // --- Arrange ---
    config()->set('queue.default', 'sync');

    $failedJobs = [];
    Event::listen(JobFailed::class, function (JobFailed $event) use (&$failedJobs): void {
        $failedJobs[] = $event;
    });

    RecordingMessageHandler::$handlerFailuresRemaining = 1;
    RecordingMessageHandler::$callbackFailure = new RuntimeException('Failure callback failed.');

    Spoolrail::subscribe('orders', 'callback-failure', RecordingMessageHandler::class);
    Spoolrail::publish('orders', Message::make('order.created', []));

    // --- Act ---
    $this->artisan('spoolrail callback-failure')->run();

    // --- Assert ---
    expect($failedJobs)->toHaveCount(1);
    expect($failedJobs[0]->exception->getMessage())->toBe('Handler failed.');
    expect(RecordingMessageHandler::$failedMessages)->toHaveCount(1);
    expect(RecordingMessageHandler::$messages)->toHaveCount(1);
});
