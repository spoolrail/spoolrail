<?php

declare(strict_types=1);

use Spoolrail\Spoolrail\Enums\PublicationOutcome;
use Spoolrail\Spoolrail\Exceptions\InvalidMessageException;
use Spoolrail\Spoolrail\Exceptions\OutboxException;
use Spoolrail\Spoolrail\Exceptions\PublicationException;

test('includes message identity and publication outcome in context when available', function (): void {
    // --- Arrange ---
    $cause = PublicationException::outcomeUnknown(new RuntimeException('Broker timed out.'));

    // --- Act ---
    $exception = OutboxException::publicationFailed(
        outboxId: 42,
        connectionName: 'rabbitmq',
        topic: 'orders',
        previous: $cause,
        messageId: '01890a5d-ac96-774b-bcd0-48f622f3e798',
    );

    // --- Assert ---
    expect($exception->getMessage())->toBe(
        'Spoolrail could not publish outbox row [42] for message [01890a5d-ac96-774b-bcd0-48f622f3e798].',
    );
    expect($exception->getPrevious())->toBe($cause);
    expect($exception->outcome)->toBe(PublicationOutcome::Unknown);
    expect($exception->published)->toBeFalse();
    expect($exception->context())->toBe([
        'spoolrail_outbox_id' => 42,
        'spoolrail_message_id' => '01890a5d-ac96-774b-bcd0-48f622f3e798',
        'spoolrail_connection' => 'rabbitmq',
        'spoolrail_topic' => 'orders',
        'spoolrail_publication_outcome' => 'Unknown',
    ]);
});

test('omits unavailable message identity and publication outcome from context', function (): void {
    // --- Arrange ---
    $cause = InvalidMessageException::mustBeObject();

    // --- Act ---
    $exception = OutboxException::publicationFailed(
        outboxId: 7,
        connectionName: 'snssqs',
        topic: 'orders',
        previous: $cause,
    );

    // --- Assert ---
    expect($exception->getMessage())->toBe('Spoolrail could not publish outbox row [7].');
    expect($exception->getPrevious())->toBe($cause);
    expect($exception->outcome)->toBeNull();
    expect($exception->published)->toBeFalse();
    expect($exception->context())->toBe([
        'spoolrail_outbox_id' => 7,
        'spoolrail_connection' => 'snssqs',
        'spoolrail_topic' => 'orders',
    ]);
});

test('explains at-least-once retention when post-publish deletion fails', function (): void {
    // --- Arrange ---
    $cause = new RuntimeException('Deadlock detected.');

    // --- Act ---
    $exception = OutboxException::deletionFailed(
        outboxId: 9,
        connectionName: 'pubsub',
        topic: 'orders',
        previous: $cause,
        messageId: '01890a5d-ac96-774b-bcd0-48f622f3e798',
    );

    // --- Assert ---
    expect($exception->getMessage())->toContain('published outbox row [9]')
        ->toContain('at-least-once delivery');
    expect($exception->getPrevious())->toBe($cause);
    expect($exception->published)->toBeTrue();
    expect($exception->context())->toBe([
        'spoolrail_outbox_id' => 9,
        'spoolrail_message_id' => '01890a5d-ac96-774b-bcd0-48f622f3e798',
        'spoolrail_connection' => 'pubsub',
        'spoolrail_topic' => 'orders',
        'spoolrail_outbox_published' => true,
    ]);
});
