<?php

declare(strict_types=1);

use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Schema;

test('indexes outbox publications by dispatch lane and sequence', function (): void {
    // --- Act ---
    $migration = require dirname(__DIR__, 3).'/database/migrations/0001_01_01_000000_create_outbox_publications_table.php';

    $migration->up();

    // --- Assert ---
    $laneIndex = collect(Schema::getIndexes('outbox_publications'))
        ->first(fn (array $index): bool => $index['columns'] === ['connection', 'topic', 'id']);

    expect($laneIndex)->not->toBeNull();
    expect(Schema::hasTable('outbox_locks'))->toBeTrue();
});

test('drops the outbox publications table on the configured database connection when rolled back', function (): void {
    // --- Arrange ---
    config()->set('database.connections.outbox', [
        'driver' => 'sqlite',
        'database' => ':memory:',
        'prefix' => '',
        'foreign_key_constraints' => true,
    ]);
    config()->set('spoolrail.outbox.database_connection', 'outbox');
    DB::purge('outbox');

    $migration = require dirname(__DIR__, 3).'/database/migrations/0001_01_01_000000_create_outbox_publications_table.php';
    $migration->up();

    // --- Act ---
    $migration->down();

    // --- Assert ---
    expect(Schema::connection('outbox')->hasTable('outbox_publications'))->toBeFalse();
    expect(Schema::connection('outbox')->hasTable('outbox_locks'))->toBeFalse();
});
