<?php

declare(strict_types=1);

use Illuminate\Database\ConnectionResolverInterface;
use Illuminate\Database\Migrations\Migrator;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Schema;

test('indexes outbox publications by dispatch lane and sequence', function (): void {
    // --- Act ---
    $this->artisan('migrate', [
        '--path' => dirname(__DIR__, 3).'/database/migrations',
        '--realpath' => true,
    ])->assertSuccessful();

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

    $migrationsPath = dirname(__DIR__, 3).'/database/migrations';

    $this->artisan('migrate', [
        '--path' => $migrationsPath,
        '--realpath' => true,
    ])->assertSuccessful();

    // --- Act ---
    $this->artisan('migrate:rollback', [
        '--path' => $migrationsPath,
        '--realpath' => true,
    ])->assertSuccessful();

    // --- Assert ---
    expect(Schema::connection('outbox')->hasTable('outbox_publications'))->toBeFalse();
    expect(Schema::connection('outbox')->hasTable('outbox_locks'))->toBeFalse();
});

test('migrates the requested database option when no outbox database connection is configured', function (): void {
    // --- Arrange ---
    config()->set('database.connections.secondary', [
        'driver' => 'sqlite',
        'database' => ':memory:',
        'prefix' => '',
        'foreign_key_constraints' => true,
    ]);
    DB::purge('secondary');

    // --- Act ---
    $this->artisan('migrate', [
        '--database' => 'secondary',
        '--path' => dirname(__DIR__, 3).'/database/migrations',
        '--realpath' => true,
    ])->assertSuccessful();

    // --- Assert ---
    expect(Schema::connection('secondary')->hasTable('outbox_publications'))->toBeTrue();
    expect(Schema::connection('secondary')->hasTable('outbox_locks'))->toBeTrue();
    expect(Schema::connection('testing')->hasTable('outbox_publications'))->toBeFalse();
    expect(Schema::connection('testing')->hasTable('outbox_locks'))->toBeFalse();
});

test('runs outbox schema changes on the migrator resolved connection', function (): void {
    // --- Arrange ---
    foreach (['pooled', 'unpooled'] as $connection) {
        config()->set("database.connections.$connection", [
            'driver' => 'sqlite',
            'database' => ':memory:',
            'prefix' => '',
            'foreign_key_constraints' => true,
        ]);
        DB::purge($connection);
    }

    config()->set('spoolrail.outbox.database_connection', 'pooled');

    Migrator::resolveConnectionsUsing(
        static fn (ConnectionResolverInterface $resolver, ?string $connection) => $resolver->connection(
            $connection === 'pooled' ? 'unpooled' : $connection,
        ),
    );

    $migrationsPath = dirname(__DIR__, 3).'/database/migrations';

    try {
        // --- Act ---
        $this->artisan('migrate', [
            '--path' => $migrationsPath,
            '--realpath' => true,
            '--pretend' => true,
        ])->assertSuccessful();

        $createdDuringPretend = Schema::connection('pooled')->hasTable('outbox_publications')
            || Schema::connection('unpooled')->hasTable('outbox_publications');

        $this->artisan('migrate', [
            '--path' => $migrationsPath,
            '--realpath' => true,
        ])->assertSuccessful();
    } finally {
        new ReflectionProperty(Migrator::class, 'connectionResolverCallback')->setValue(null, null);
    }

    // --- Assert ---
    expect($createdDuringPretend)->toBeFalse();
    expect(Schema::connection('unpooled')->hasTable('outbox_publications'))->toBeTrue();
    expect(Schema::connection('unpooled')->hasTable('outbox_locks'))->toBeTrue();
    expect(Schema::connection('pooled')->hasTable('outbox_publications'))->toBeFalse();
    expect(Schema::connection('pooled')->hasTable('outbox_locks'))->toBeFalse();
});

test('creates and drops configured outbox tables', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.table_names.publications', 'billing_outbox_publications');
    config()->set('spoolrail.outbox.table_names.locks', 'billing_outbox_locks');
    $migrationsPath = dirname(__DIR__, 3).'/database/migrations';

    // --- Act ---
    $this->artisan('migrate', [
        '--path' => $migrationsPath,
        '--realpath' => true,
    ])->assertSuccessful();

    $createdPublications = Schema::hasTable('billing_outbox_publications');
    $createdLocks = Schema::hasTable('billing_outbox_locks');
    $laneIndex = collect(Schema::getIndexes('billing_outbox_publications'))
        ->first(fn (array $index): bool => $index['columns'] === ['connection', 'topic', 'id']);
    $createdDefaultPublications = Schema::hasTable('outbox_publications');
    $createdDefaultLocks = Schema::hasTable('outbox_locks');

    $this->artisan('migrate:rollback', [
        '--path' => $migrationsPath,
        '--realpath' => true,
    ])->assertSuccessful();

    // --- Assert ---
    expect($createdPublications)->toBeTrue();
    expect($createdLocks)->toBeTrue();
    expect($laneIndex)->not->toBeNull();
    expect($createdDefaultPublications)->toBeFalse();
    expect($createdDefaultLocks)->toBeFalse();
    expect(Schema::hasTable('billing_outbox_publications'))->toBeFalse();
    expect(Schema::hasTable('billing_outbox_locks'))->toBeFalse();
});
