<?php

declare(strict_types=1);

use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Spoolrail\Spoolrail\Exceptions\InvalidMessageException;
use Spoolrail\Spoolrail\Exceptions\MessageTooLargeException;
use Spoolrail\Spoolrail\Exceptions\OutboxException;
use Spoolrail\Spoolrail\Exceptions\PublicationException;
use Spoolrail\Spoolrail\Exceptions\SpoolrailException;
use Spoolrail\Spoolrail\Exceptions\TopologyException;

test('keeps package exceptions within caller-relevant catch boundaries', function (string $exception, string $parent): void {
    expect(is_a($exception, SpoolrailException::class, true))->toBeTrue();
    expect(is_a($exception, $parent, true))->toBeTrue();
})->with([
    'configuration' => [ConfigurationException::class, InvalidArgumentException::class],
    'invalid message' => [InvalidMessageException::class, InvalidArgumentException::class],
    'message too large' => [MessageTooLargeException::class, InvalidMessageException::class],
    'publication' => [PublicationException::class, RuntimeException::class],
    'outbox' => [OutboxException::class, RuntimeException::class],
    'topology' => [TopologyException::class, RuntimeException::class],
    'consumer' => [ConsumerException::class, RuntimeException::class],
]);
