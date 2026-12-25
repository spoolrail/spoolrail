<?php

declare(strict_types=1);

use Illuminate\Console\Command;
use Illuminate\Queue\Events\JobQueued;
use Illuminate\Support\Facades\Artisan;
use Illuminate\Support\Facades\Event;
use Illuminate\Support\Str;
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\Jobs\HandleMessageJob;
use Spoolrail\Spoolrail\Message;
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

test('synchronizes, reconciles, and deletes FIFO SNS/SQS topology', function (): void {
    // --- Arrange ---
    Spoolrail::subscribe($this->externalTopic, $this->externalSubscription, RecordingMessageHandler::class)
        ->onConnection('snssqs');

    // --- Act & Assert: create and idempotent re-sync ---
    $firstSync = $this->artisan('spoolrail:ensure-topology')->run();
    $secondSync = Artisan::call('spoolrail:ensure-topology');
    $secondSyncOutput = Str::squish(Artisan::output());
    $queueUrl = $this->externalSqsQueueUrl();

    expect($firstSync)->toBe(Command::SUCCESS);
    expect($secondSync)->toBe(Command::SUCCESS, $secondSyncOutput);
    expect($this->externalSnsTopicAttributes())->toMatchArray([
        'FifoTopic' => 'true',
        'FifoThroughputScope' => 'MessageGroup',
    ]);
    expect($this->externalSqsQueueAttributes())->toMatchArray([
        'FifoQueue' => 'true',
        'DeduplicationScope' => 'messageGroup',
        'FifoThroughputLimit' => 'perMessageGroupId',
        'VisibilityTimeout' => '30',
    ]);

    // --- Act & Assert: in-place visibility timeout reconciliation ---
    config()->set('spoolrail.connections.snssqs.visibility_timeout', 45);
    app(SpoolrailManager::class)->forgetConnection('snssqs');

    $reconcile = Artisan::call('spoolrail:ensure-topology');
    $reconcileOutput = Str::squish(Artisan::output());

    expect($reconcile)->toBe(Command::SUCCESS, $reconcileOutput);
    expect($this->externalSqsQueueUrl())->toBe($queueUrl);
    $this->waitUntilExternalSqsQueueAttributeEquals('VisibilityTimeout', '45');
    expect($this->externalSqsQueueAttributes()['VisibilityTimeout'])->toBe('45');

    // --- Act & Assert: refuse topic deletion while subscribed, then delete after route removal ---
    $deleteWhileSubscribed = $this->artisan('spoolrail:delete-topic', [
        'topic' => $this->externalTopic,
        '--connection' => 'snssqs',
    ])
        ->expectsOutputToContain('while it has subscriptions')
        ->run();

    expect($deleteWhileSubscribed)->toBe(Command::FAILURE);

    Spoolrail::connection('snssqs')->topology()?->deleteSubscription(
        $this->externalSqsQueueName(),
    );

    $deleteTopic = $this->artisan('spoolrail:delete-topic', [
        'topic' => $this->externalTopic,
        '--connection' => 'snssqs',
    ])
        ->expectsOutputToContain("Deleted topic [$this->externalTopic] from connection [snssqs].")
        ->run();

    expect($deleteTopic)->toBe(Command::SUCCESS);
    $this->waitUntilExternalSqsQueueAbsent();
    expect($this->externalSqsQueueExists())->toBeFalse();
    expect($this->externalSnsTopicExists())->toBeFalse();
});

test('synchronizes standard SNS/SQS topology and delivers raw fanout with headers and optional fair-queue group', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.snssqs.fifo', false);
    app(SpoolrailManager::class)->forgetConnection('snssqs');

    Spoolrail::subscribe($this->externalTopic, $this->externalSubscription, RecordingMessageHandler::class)
        ->onConnection('snssqs');

    // --- Act ---
    $firstSync = $this->artisan('spoolrail:ensure-topology')->run();
    $secondSync = $this->artisan('spoolrail:ensure-topology')->run();
    $connection = Spoolrail::connection('snssqs');
    $withGroup = $connection->publish(
        $this->externalTopic,
        Message::make('order.created', ['sequence' => 'grouped']),
        ['correlation-id' => 'std-42'],
        orderingKey: 'tenant:42',
    );
    $withoutGroup = $connection->publish(
        $this->externalTopic,
        Message::make('order.created', ['sequence' => 'ungrouped']),
    );

    $consumer = app(SubscriptionConsumer::class);
    /** @var array<string, HandleMessageJob> $jobsBySequence */
    $jobsBySequence = [];
    Event::listen(JobQueued::class, static function (JobQueued $event) use ($consumer, &$jobsBySequence): void {
        if (! $event->job instanceof HandleMessageJob) {
            return;
        }

        $sequence = $event->job->message->payload['sequence'] ?? null;

        if (is_string($sequence)) {
            $jobsBySequence[$sequence] = $event->job;
        }

        if (count($jobsBySequence) === 2) {
            $consumer->stop();
        }
    });
    $this->runExternalOperationWithin(90, function () use ($consumer): void {
        $consumer->consume([$this->externalSubscription]);
    });

    // --- Assert ---
    expect($firstSync)->toBe(Command::SUCCESS);
    expect($secondSync)->toBe(Command::SUCCESS);
    expect($this->externalSnsTopicAttributes($this->externalTopic, fifo: false)['FifoTopic'] ?? 'false')
        ->toBe('false');
    expect($this->externalSqsQueueAttributes($this->externalSubscription, fifo: false)['FifoQueue'] ?? 'false')
        ->toBe('false');
    expect($this->consumerFailures)->toBe([]);
    expect($jobsBySequence)->toHaveKeys(['grouped', 'ungrouped']);
    expect($jobsBySequence['grouped']->message->id)->toBe($withGroup->id);
    expect($jobsBySequence['grouped']->message->transport?->headers)->toMatchArray(['correlation-id' => 'std-42']);
    expect($jobsBySequence['grouped']->message->transport?->orderingKey)->toBe('tenant:42');
    expect($jobsBySequence['grouped']->message->transport?->transportMessageId)->not->toBeEmpty();
    expect($jobsBySequence['grouped']->message->transport?->transportPublishedAt)->not->toBeNull();
    expect($jobsBySequence['ungrouped']->message->id)->toBe($withoutGroup->id);
    expect($jobsBySequence['ungrouped']->message->transport?->orderingKey)->toBeNull();
});
