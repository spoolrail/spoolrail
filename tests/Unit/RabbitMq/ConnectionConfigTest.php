<?php

declare(strict_types=1);

use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\RabbitMq\ConnectionConfig;
use Spoolrail\Spoolrail\RabbitMq\ManagementConfig;

test('interprets the complete RabbitMQ connection configuration', function (): void {
    $config = new ConnectionConfig('events', [
        'scheme' => 'amqps',
        'host' => 'rabbit.internal',
        'port' => '5679',
        'username' => 'publisher@tenant',
        'password' => 'p@ss',
        'vhost' => 'orders/production',
        'ca_file' => __FILE__,
        'connection_timeout' => '7',
        'publisher_confirm_timeout' => '17',
        'heartbeat' => '0',
        'prefetch' => '65535',
        'single_active_consumer' => false,
        'management' => [
            'url' => 'https://rabbit.internal:15671/api/',
            'username' => 'topology',
            'password' => 'secret',
            'ca_file' => __DIR__.'/../Topology/OwnershipPrefixTest.php',
        ],
    ]);

    $managementConfig = $config->management();

    expect($config->scheme())->toBe('amqps');
    expect($config->hosts())->toBe(['rabbit.internal']);
    expect($config->port())->toBe(5_679);
    expect($config->username())->toBe('publisher@tenant');
    expect($config->password())->toBe('p@ss');
    expect($config->virtualHost())->toBe('orders/production');
    expect($config->caFile())->toBe(__FILE__);
    expect($config->connectionTimeout())->toBe(7);
    expect($config->heartbeat())->toBe(0);
    expect($config->publisherConfirmTimeout())->toBe(17);
    expect($config->prefetch())->toBe(65_535);
    expect($config->singleActiveConsumer())->toBeFalse();
    expect($managementConfig->url)->toBe('https://rabbit.internal:15671/api');
    expect($managementConfig->username)->toBe('topology');
    expect($managementConfig->password)->toBe('secret');
    expect($managementConfig->caFile)->toBe(__DIR__.'/../Topology/OwnershipPrefixTest.php');
});

test('applies RabbitMQ local defaults and keeps management TLS trust independent', function (): void {
    $config = new ConnectionConfig('events', [
        'ca_file' => __FILE__,
    ]);

    $managementConfig = $config->management();

    expect($config->scheme())->toBe('amqp');
    expect($config->hosts())->toBe(['127.0.0.1']);
    expect($config->port())->toBe(5_672);
    expect($config->username())->toBe('guest');
    expect($config->password())->toBe('guest');
    expect($config->virtualHost())->toBe('/');
    expect($config->connectionTimeout())->toBe(3);
    expect($config->heartbeat())->toBe(60);
    expect($config->publisherConfirmTimeout())->toBe(60);
    expect($config->prefetch())->toBe(10);
    expect($config->singleActiveConsumer())->toBeTrue();
    expect($managementConfig->url)->toBe('http://127.0.0.1:15672');
    expect($managementConfig->username)->toBe('guest');
    expect($managementConfig->password)->toBe('guest');
    expect($managementConfig->caFile)->toBeNull();
});

test('preserves the configured order of multiple RabbitMQ hosts', function (): void {
    $config = new ConnectionConfig('events', [
        'hosts' => [
            'rabbit-a.internal',
            'rabbit-b.internal',
        ],
    ]);

    expect($config->hosts())->toBe([
        'rabbit-a.internal',
        'rabbit-b.internal',
    ]);
});

test('tolerates a null host alongside a hosts list and normalizes blank CA file paths to null', function (): void {
    $config = new ConnectionConfig('events', [
        'host' => null,
        'hosts' => ['rabbit-a.internal', 'rabbit-b.internal'],
        'ca_file' => '',
        'management' => [
            'ca_file' => '',
        ],
    ]);

    expect($config->hosts())->toBe(['rabbit-a.internal', 'rabbit-b.internal']);
    expect($config->caFile())->toBeNull();
    expect($config->management()->caFile)->toBeNull();
});

test('keeps management validation lazy until management configuration is requested', function (): void {
    $config = new ConnectionConfig('events', [
        'management' => [
            'url' => 'not-a-valid-url',
        ],
    ]);

    expect($config->hosts())->toBe(['127.0.0.1']);
    expect(fn (): ManagementConfig => $config->management())
        ->toThrow(ConfigurationException::class, 'setting [management.url]');
});

test('rejects invalid AMQP settings eagerly', function (array $config, string $setting): void {
    expect(fn (): ConnectionConfig => new ConnectionConfig('events', $config))
        ->toThrow(function (ConfigurationException $exception) use ($setting): void {
            expect($exception->getMessage())->toContain("setting [$setting]");
        });
})->with([
    'host and hosts together' => [[
        'host' => 'rabbit-a.internal',
        'hosts' => ['rabbit-b.internal'],
    ], 'hosts'],
    'empty hosts list' => [['hosts' => []], 'hosts'],
    'associative hosts array' => [['hosts' => ['primary' => 'rabbit-a.internal']], 'hosts'],
    'string hosts value' => [['hosts' => 'rabbit-a.internal'], 'hosts'],
    'blank hostname in hosts' => [['hosts' => ['   ']], 'hosts'],
    'non-string host' => [['host' => 123], 'host'],
    'blank host' => [['host' => '   '], 'host'],
    'unsupported scheme' => [['scheme' => 'https'], 'scheme'],
    'port below minimum' => [['port' => 0], 'port'],
    'port above maximum' => [['port' => 65_536], 'port'],
    'non-canonical port string' => [['port' => '+5672'], 'port'],
    'boolean prefetch' => [['prefetch' => true], 'prefetch'],
    'prefetch below minimum' => [['prefetch' => 0], 'prefetch'],
    'prefetch above maximum' => [['prefetch' => 65_536], 'prefetch'],
    'negative heartbeat' => [['heartbeat' => -1], 'heartbeat'],
    'heartbeat above maximum' => [['heartbeat' => 65_536], 'heartbeat'],
    'zero connection timeout' => [['connection_timeout' => 0], 'connection_timeout'],
    'zero confirm timeout' => [['publisher_confirm_timeout' => 0], 'publisher_confirm_timeout'],
    'non-string username' => [['username' => 42], 'username'],
    'non-string ca_file' => [['ca_file' => ['cert.pem']], 'ca_file'],
]);

test('allows one management credential to override its corresponding AMQP credential', function (): void {
    $config = new ConnectionConfig('events', [
        'username' => 'publisher',
        'password' => 'publisher-secret',
        'management' => [
            'username' => 'topology',
        ],
    ]);

    expect($config->management())
        ->username->toBe('topology')
        ->password->toBe('publisher-secret');
});

test('rejects management URLs with credentials, queries, or fragments', function (array $management, string $setting): void {
    $config = new ConnectionConfig('events', [
        'management' => $management,
    ]);

    expect(fn (): ManagementConfig => $config->management())
        ->toThrow(function (ConfigurationException $exception) use ($setting): void {
            expect($exception->getMessage())->toContain("setting [$setting]");
        });
})->with([
    'embedded credentials' => [[
        'url' => 'https://admin:secret@rabbit.internal:15671/api',
    ], 'management.url'],
    'query' => [[
        'url' => 'https://rabbit.internal:15671/api?tenant=warehouse',
    ], 'management.url'],
    'fragment' => [[
        'url' => 'https://rabbit.internal:15671/api#topology',
    ], 'management.url'],
]);

test('never includes configured credentials in config diagnostics', function (): void {
    $connectionConfig = new ConnectionConfig('events', [
        'management' => [
            'url' => 'https://topology:management-secret@rabbit.internal:15671/api',
        ],
    ]);

    expect(fn (): ManagementConfig => $connectionConfig->management())
        ->toThrow(function (ConfigurationException $exception): void {
            expect($exception->getMessage())
                ->not->toContain('topology')
                ->not->toContain('management-secret');
        });
});
