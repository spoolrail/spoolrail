<?php

declare(strict_types=1);

use Spoolrail\Spoolrail\Facades\Spoolrail;

test('isolates topology and transport driver calls while faked', function (): void {
    // --- Arrange ---
    Spoolrail::fake();
    $connection = Spoolrail::connection('rabbitmq');

    // --- Act & Assert ---
    expect($connection->topology())->toBeNull();
    $connection->close();
    expect(fn () => $connection->consumerDriver())
        ->toThrow(LogicException::class, 'Cannot resolve a transport driver while Spoolrail is faked.');
});
