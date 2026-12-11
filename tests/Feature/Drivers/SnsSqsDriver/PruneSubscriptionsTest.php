<?php

declare(strict_types=1);

use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\Subscriptions\Subscription;
use Spoolrail\Spoolrail\Tests\Concerns\InteractsWithSnsSqs;
use Spoolrail\Spoolrail\Tests\Fixtures\RecordingMessageHandler;

uses(InteractsWithSnsSqs::class);

test('deletes only AWS queues and subscriptions under a retired ownership prefix without touching a longer active prefix', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.prefix', 'billing-v2');
    Spoolrail::subscribe('orders', 'invoices', RecordingMessageHandler::class)
        ->onConnection('snssqs');
    $this->artisan('spoolrail:ensure-topology')->run();

    $retiredSubscription = new Subscription(
        'orders',
        'invoices',
        RecordingMessageHandler::class,
        static function (): void {},
    );
    Spoolrail::connection('snssqs')->topology()?->planSync(
        [$retiredSubscription],
        'billing',
    )->apply();

    // --- Act ---
    $exitCode = $this->artisan(
        'spoolrail:prune-subscriptions --connection=snssqs --retired-prefix=billing --force',
    )
        ->expectsOutputToContain('Deleted subscription resource [billing--invoices.fifo].')
        ->run();

    // --- Assert ---
    expect($exitCode)->toBe(0);
    expect($this->sqsQueueExists('invoices', ownershipPrefix: 'billing-v2'))->toBeTrue();
    expect($this->sqsQueueExists('invoices', ownershipPrefix: 'billing'))->toBeFalse();

    $endpoints = array_column(
        $this->sns->listSubscriptionsByTopic([
            'TopicArn' => $this->snsTopicArn('orders'),
        ])->get('Subscriptions') ?? [],
        'Endpoint',
    );
    expect($endpoints)->toContain(
        "arn:aws:sqs:$this->awsRegion:$this->awsAccountId:billing-v2--invoices.fifo",
    );
    expect($endpoints)->not->toContain(
        "arn:aws:sqs:$this->awsRegion:$this->awsAccountId:billing--invoices.fifo",
    );
});
