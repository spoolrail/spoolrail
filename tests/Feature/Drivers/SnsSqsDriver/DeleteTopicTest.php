<?php

declare(strict_types=1);

use Illuminate\Console\Command;
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\Tests\Concerns\InteractsWithSnsSqs;
use Spoolrail\Spoolrail\Tests\Fixtures\RecordingMessageHandler;

uses(InteractsWithSnsSqs::class);

test('deletes an AWS topic only after its receive route has been explicitly retired', function (): void {
    // --- Arrange ---
    Spoolrail::subscribe('orders', 'warehouse-orders', RecordingMessageHandler::class)
        ->onConnection('snssqs');
    $this->artisan('spoolrail:ensure-topology')->run();

    // --- Act ---
    $whileSubscribed = $this->artisan(
        'spoolrail:delete-topic orders --connection=snssqs',
    )
        ->expectsOutputToContain('while it has subscriptions')
        ->run();

    // --- Assert ---
    expect($whileSubscribed)->toBe(Command::FAILURE);

    Spoolrail::connection('snssqs')->topology()?->deleteSubscription(
        $this->sqsQueueName('warehouse-orders'),
    );

    $exitCode = $this->artisan(
        'spoolrail:delete-topic orders --connection=snssqs',
    )
        ->expectsOutputToContain('Deleted topic [orders] from connection [snssqs].')
        ->run();

    expect($exitCode)->toBe(0);
    expect($this->sqsQueueExists('warehouse-orders'))->toBeFalse();
    expect($this->snsTopicExists('orders'))->toBeFalse();
});
