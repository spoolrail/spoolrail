<?php

declare(strict_types=1);

use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\SnsSqs\ConnectionConfig;

test('uses AWS connection defaults with provider-chain credentials', function (): void {
    $config = new ConnectionConfig('snssqs', [
        'region' => 'us-east-1',
        'account_id' => '123456789012',
    ]);

    expect($config->fifo())->toBeTrue();
    expect($config->connectionTimeout())->toBe(3);
    expect($config->requestTimeout())->toBe(60);
    expect($config->publishTimeout())->toBe(10);
    expect($config->credentials())->toBeNull();
    expect($config->clientOptions())->not->toHaveKey('credentials');
});

test('defaults the SQS receive batch size to ten', function (): void {
    $config = new ConnectionConfig('snssqs', [
        'region' => 'us-east-1',
        'account_id' => '123456789012',
    ]);

    expect($config->receiveBatchSize())->toBe(10);
});

test('accepts one as the SQS receive batch size', function (): void {
    $config = new ConnectionConfig('snssqs', [
        'region' => 'us-east-1',
        'account_id' => '123456789012',
        'receive_batch_size' => 1,
    ]);

    expect($config->receiveBatchSize())->toBe(1);
});

test('defaults the SQS visibility timeout to thirty seconds', function (): void {
    $config = new ConnectionConfig('snssqs', [
        'region' => 'us-east-1',
        'account_id' => '123456789012',
    ]);

    expect($config->visibilityTimeout())->toBe(30);
});

test('accepts twelve hours as the SQS visibility timeout', function (): void {
    $config = new ConnectionConfig('snssqs', [
        'region' => 'us-east-1',
        'account_id' => '123456789012',
        'visibility_timeout' => 43_200,
    ]);

    expect($config->visibilityTimeout())->toBe(43_200);
});

test('retains SDK retries only for ordinary clients', function (): void {
    $config = new ConnectionConfig('snssqs', [
        'region' => 'us-east-1',
        'account_id' => '123456789012',
    ]);

    expect($config->clientOptions())->not->toHaveKey('retries');
    expect($config->singleAttemptClientOptions()['retries'])->toBe(0);
});

test('passes a complete static credential set and custom endpoint to AWS clients', function (): void {
    $config = new ConnectionConfig('snssqs', [
        'key' => 'access-key',
        'secret' => 'secret-key',
        'token' => 'session-token',
        'region' => 'eu-west-1',
        'account_id' => '123456789012',
        'endpoint' => 'http://127.0.0.1:4566/',
        'fifo' => false,
        'connection_timeout' => 7,
        'request_timeout' => 29,
    ]);

    $options = $config->clientOptions();

    expect($config->fifo())->toBeFalse();
    expect($config->endpoint())->toBe('http://127.0.0.1:4566');
    expect($options['credentials'])->toBe([
        'key' => 'access-key',
        'secret' => 'secret-key',
        'token' => 'session-token',
    ]);
    expect($options['http'])->toBe([
        'connect_timeout' => 7,
        'timeout' => 29,
    ]);
});

test('accepts canonical base-10 integer strings for AWS numeric settings', function (): void {
    $config = new ConnectionConfig('snssqs', [
        'region' => 'us-east-1',
        'account_id' => '123456789012',
        'receive_batch_size' => '5',
        'visibility_timeout' => '45',
        'connection_timeout' => '4',
        'request_timeout' => '25',
        'publish_timeout' => '15',
    ]);

    expect($config->receiveBatchSize())->toBe(5);
    expect($config->visibilityTimeout())->toBe(45);
    expect($config->connectionTimeout())->toBe(4);
    expect($config->requestTimeout())->toBe(25);
    expect($config->publishTimeout())->toBe(15);
});

test('rejects partial static credentials', function (array $credentials): void {
    expect(fn (): ConnectionConfig => new ConnectionConfig('snssqs', [
        ...$credentials,
        'region' => 'us-east-1',
        'account_id' => '123456789012',
    ]))->toThrow(
        ConfigurationException::class,
        'must provide both [key] and [secret]',
    );
})->with([
    'key only' => [['key' => 'access-key']],
    'secret only' => [['secret' => 'secret-key']],
    'token only' => [['token' => 'session-token']],
    'key and token' => [['key' => 'access-key', 'token' => 'session-token']],
]);

test('rejects invalid connection settings', function (array $changes, string $message): void {
    expect(fn (): ConnectionConfig => new ConnectionConfig('snssqs', [
        'region' => 'us-east-1',
        'account_id' => '123456789012',
        ...$changes,
    ]))->toThrow(ConfigurationException::class, $message);
})->with([
    'account ID' => [['account_id' => '1234'], 'must be a 12-digit AWS account ID'],
    'connection timeout' => [['connection_timeout' => 0], 'must be a positive integer'],
    'request timeout' => [['request_timeout' => -1], 'must be a positive integer'],
    'publish timeout' => [['publish_timeout' => 0], 'must be a positive integer'],
    'non-canonical receive batch size' => [['receive_batch_size' => '+1'], 'must be an integer from 1 through 10'],
    'boolean receive batch size' => [['receive_batch_size' => true], 'must be an integer from 1 through 10'],
    'receive batch size below minimum' => [['receive_batch_size' => 0], 'must be an integer from 1 through 10'],
    'receive batch size above maximum' => [['receive_batch_size' => 11], 'must be an integer from 1 through 10'],
    'non-canonical visibility timeout' => [['visibility_timeout' => ' 30 '], 'must be an integer from 1 through 43200'],
    'visibility timeout below minimum' => [['visibility_timeout' => 0], 'must be an integer from 1 through 43200'],
    'visibility timeout above maximum' => [['visibility_timeout' => 43_201], 'must be an integer from 1 through 43200'],
    'FIFO mode' => [['fifo' => 'true'], 'must be a boolean'],
]);
