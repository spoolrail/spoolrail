<?php

declare(strict_types=1);

use Aws\Exception\CredentialsException;
use Aws\Sqs\Exception\SqsException;
use Google\ApiCore\ApiException;
use Google\Rpc\Code;
use Illuminate\Contracts\Foundation\Application;
use Spoolrail\Spoolrail\Contracts\CanClose;
use Spoolrail\Spoolrail\Contracts\CanWaitForConsumerIo;
use Spoolrail\Spoolrail\Contracts\Driver;
use Spoolrail\Spoolrail\Delivery;
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\PubSub\Receipt as PubSubReceipt;
use Spoolrail\Spoolrail\SnsSqs\Receipt as SnsSqsReceipt;
use Spoolrail\Spoolrail\SpoolrailManager;

test('lazily creates and caches a custom connection with its unchanged config', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.custom', [
        'driver' => 'custom',
        'label' => 'registered',
    ]);

    $driver = Mockery::mock(Driver::class);
    $created = 0;
    $receivedApplication = null;
    $receivedConfig = null;
    $receivedConnectionName = null;

    Spoolrail::extend('custom', function (Application $app, array $config, string $connectionName) use ($driver, &$created, &$receivedApplication, &$receivedConfig, &$receivedConnectionName): Driver {
        $created++;
        $receivedApplication = $app;
        $receivedConfig = $config;
        $receivedConnectionName = $connectionName;

        return $driver;
    });

    // --- Act ---
    $createdBeforeRequest = $created;
    $connection = Spoolrail::connection('custom');
    $cached = Spoolrail::connection('custom');

    // --- Assert ---
    expect($createdBeforeRequest)->toBe(0);
    expect($created)->toBe(1);
    expect($connection)->toBe($cached);
    expect($receivedApplication)->toBe(app());
    expect($receivedConnectionName)->toBe('custom');
    expect($receivedConfig)->toBe([
        'driver' => 'custom',
        'label' => 'registered',
    ]);
});

test('releases a discarded manager and destroys its driver immediately without cyclic garbage collection', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.connections.ephemeral', ['driver' => 'ephemeral']);

    $destructed = 0;
    $sandbox = clone app();
    $manager = $sandbox->make(SpoolrailManager::class);
    $weakManager = WeakReference::create($manager);

    $manager->extend('ephemeral', static function () use (&$destructed): Driver {
        return new class($destructed) implements CanClose, Driver
        {
            public function __construct(private int &$destructed) {}

            public function __destruct()
            {
                $this->destructed++;
            }

            public function publish(string $topic, string $body, array $headers, ?string $orderingKey = null): void {}

            public function receive(string $subscription, Closure $received, Closure $fail): void {}

            public function acknowledge(Delivery $delivery, Closure $acknowledged, Closure $fail): void {}

            public function release(Delivery $delivery, Closure $released, Closure $fail): void {}

            public function close(): void {}
        };
    });

    $manager->connection('ephemeral');

    // --- Act ---
    unset($manager);
    $sandbox->flush();
    unset($sandbox);

    // --- Assert ---
    expect($weakManager->get())->toBeNull();
    expect($destructed)->toBe(1);
});

test('releases a discarded manager with a lazy outbox connection immediately without cyclic garbage collection', function (): void {
    // --- Arrange ---
    config()->set('spoolrail.outbox.enabled', true);

    $sandbox = clone app();
    $manager = $sandbox->make(SpoolrailManager::class);
    $weakManager = WeakReference::create($manager);

    $manager->connection();

    // --- Act ---
    unset($manager);
    $sandbox->flush();
    unset($sandbox);

    // --- Assert ---
    expect($weakManager->get())->toBeNull();
});

test('rejects SQS HTTP 400 settlement responses as SqsException through the consumer HTTP stack', function (): void {
    // --- Arrange ---
    [$server, $address] = loopbackHttpServer();
    config()->set('spoolrail.consumer.idle_wait_milliseconds', 10);
    config()->set('spoolrail.connections.snssqs', [
        'driver' => 'snssqs',
        'key' => 'test-key',
        'secret' => 'test-secret',
        'region' => 'us-east-1',
        'account_id' => '123456789012',
        'endpoint' => "http://$address",
    ]);

    $driver = Spoolrail::connection('snssqs')->consumerDriver();
    $acknowledged = false;
    $failure = null;
    $errorBody = json_encode([
        '__type' => 'com.amazonaws.sqs#ReceiptHandleIsInvalid',
        'message' => 'The input receipt handle is invalid.',
    ], JSON_THROW_ON_ERROR);

    try {
        // --- Act ---
        $driver->acknowledge(
            new Delivery('{}', new SnsSqsReceipt("http://$address/123456789012/warehouse-orders.fifo", 'bad-handle')),
            function () use (&$acknowledged): void {
                $acknowledged = true;
            },
            function (Throwable $exception) use (&$failure): void {
                $failure = $exception;
            },
        );

        $requests = driveLoopbackUntilSettled(
            $server,
            $driver,
            static function () use (&$acknowledged, &$failure): bool {
                return $acknowledged || $failure instanceof Throwable;
            },
            static fn (): string => httpResponse(400, 'Bad Request', 'application/x-amz-json-1.0', $errorBody),
        );
    } finally {
        if ($driver instanceof CanClose) {
            $driver->close();
        }
        fclose($server);
    }

    // --- Assert ---
    expect($requests)->toBe(1);
    expect($acknowledged)->toBeFalse();
    expect($failure)->toBeInstanceOf(SqsException::class);
    expect($failure->getAwsErrorCode())->toBe('ReceiptHandleIsInvalid');
    expect($failure->getStatusCode())->toBe(400);
});

test('retries and rejects SQS HTTP 503 settlement responses as SqsException through the consumer HTTP stack', function (): void {
    // --- Arrange ---
    [$server, $address] = loopbackHttpServer();
    config()->set('spoolrail.consumer.idle_wait_milliseconds', 10);
    config()->set('spoolrail.connections.snssqs', [
        'driver' => 'snssqs',
        'key' => 'test-key',
        'secret' => 'test-secret',
        'region' => 'us-east-1',
        'account_id' => '123456789012',
        'endpoint' => "http://$address",
    ]);

    $driver = Spoolrail::connection('snssqs')->consumerDriver();
    $acknowledged = false;
    $failure = null;
    $errorBody = json_encode([
        '__type' => 'com.amazonaws.sqs#ServiceUnavailable',
        'message' => 'SQS is temporarily unavailable.',
    ], JSON_THROW_ON_ERROR);

    try {
        // --- Act ---
        $driver->acknowledge(
            new Delivery('{}', new SnsSqsReceipt("http://$address/123456789012/warehouse-orders.fifo", 'handle-1')),
            function () use (&$acknowledged): void {
                $acknowledged = true;
            },
            function (Throwable $exception) use (&$failure): void {
                $failure = $exception;
            },
        );

        $requests = driveLoopbackUntilSettled(
            $server,
            $driver,
            static function () use (&$acknowledged, &$failure): bool {
                return $acknowledged || $failure instanceof Throwable;
            },
            static fn (): string => httpResponse(503, 'Service Unavailable', 'application/x-amz-json-1.0', $errorBody),
            timeoutSeconds: 8.0,
        );
    } finally {
        if ($driver instanceof CanClose) {
            $driver->close();
        }
        fclose($server);
    }

    // --- Assert ---
    expect($requests)->toBe(3);
    expect($acknowledged)->toBeFalse();
    expect($failure)->toBeInstanceOf(SqsException::class);
    expect($failure->getStatusCode())->toBe(503);
});

test('settles async SQS consumer operations without deadlocking when container credentials fail', function (): void {
    // --- Arrange ---
    $missingSharedFile = sys_get_temp_dir().'/spoolrail-missing-aws-file-'.uniqid('', true);
    $restoreEnv = overrideAwsEnvironment([
        'AWS_ACCESS_KEY_ID' => null,
        'AWS_SECRET_ACCESS_KEY' => null,
        'AWS_SESSION_TOKEN' => null,
        'AWS_WEB_IDENTITY_TOKEN_FILE' => null,
        'AWS_ROLE_ARN' => null,
        'AWS_PROFILE' => null,
        'AWS_SHARED_CREDENTIALS_FILE' => $missingSharedFile,
        'AWS_CONFIG_FILE' => $missingSharedFile,
        'AWS_CONTAINER_CREDENTIALS_RELATIVE_URI' => null,
        'AWS_CONTAINER_CREDENTIALS_FULL_URI' => 'http://127.0.0.1:1/creds',
        'AWS_METADATA_SERVICE_NUM_ATTEMPTS' => '1',
        'AWS_METADATA_SERVICE_TIMEOUT' => '1',
    ]);

    config()->set('spoolrail.consumer.idle_wait_milliseconds', 10);
    config()->set('spoolrail.connections.snssqs', [
        'driver' => 'snssqs',
        'region' => 'us-east-1',
        'account_id' => '123456789012',
        'endpoint' => 'http://127.0.0.1:1',
    ]);

    $driver = Spoolrail::connection('snssqs')->consumerDriver();
    $acknowledged = false;
    $failure = null;

    try {
        // --- Act ---
        $driver->acknowledge(
            new Delivery('{}', new SnsSqsReceipt('http://127.0.0.1:1/123456789012/warehouse-orders.fifo', 'handle-1')),
            function () use (&$acknowledged): void {
                $acknowledged = true;
            },
            function (Throwable $exception) use (&$failure): void {
                $failure = $exception;
            },
        );

        $deadline = microtime(true) + 0.5;

        while (! $acknowledged && ! $failure instanceof Throwable && microtime(true) < $deadline) {
            if ($driver instanceof CanWaitForConsumerIo) {
                $driver->waitForConsumerIo();
            }
        }
    } finally {
        if ($driver instanceof CanClose) {
            $driver->close();
        }
        $restoreEnv();
    }

    // --- Assert ---
    expect($acknowledged)->toBeFalse();
    expect($failure)->toBeInstanceOf(CredentialsException::class);
});

test('resolves default provider credentials for async SQS consumer operations when static keys are omitted', function (): void {
    // --- Arrange ---
    [$server, $address] = loopbackHttpServer();
    $missingSharedFile = sys_get_temp_dir().'/spoolrail-missing-aws-file-'.uniqid('', true);
    $restoreEnv = overrideAwsEnvironment([
        'AWS_ACCESS_KEY_ID' => 'env-access-key',
        'AWS_SECRET_ACCESS_KEY' => 'env-secret-key',
        'AWS_SESSION_TOKEN' => null,
        'AWS_WEB_IDENTITY_TOKEN_FILE' => null,
        'AWS_ROLE_ARN' => null,
        'AWS_PROFILE' => null,
        'AWS_SHARED_CREDENTIALS_FILE' => $missingSharedFile,
        'AWS_CONFIG_FILE' => $missingSharedFile,
        'AWS_CONTAINER_CREDENTIALS_RELATIVE_URI' => null,
        'AWS_CONTAINER_CREDENTIALS_FULL_URI' => null,
    ]);

    config()->set('spoolrail.consumer.idle_wait_milliseconds', 10);
    config()->set('spoolrail.connections.snssqs', [
        'driver' => 'snssqs',
        'region' => 'us-east-1',
        'account_id' => '123456789012',
        'endpoint' => "http://$address",
    ]);

    $driver = Spoolrail::connection('snssqs')->consumerDriver();
    $acknowledged = false;
    $failure = null;
    $successBody = json_encode([
        'Successful' => [['Id' => '0']],
        'Failed' => [],
    ], JSON_THROW_ON_ERROR);

    try {
        // --- Act ---
        $driver->acknowledge(
            new Delivery('{}', new SnsSqsReceipt("http://$address/123456789012/warehouse-orders.fifo", 'handle-1')),
            function () use (&$acknowledged): void {
                $acknowledged = true;
            },
            function (Throwable $exception) use (&$failure): void {
                $failure = $exception;
            },
        );

        $requests = driveLoopbackUntilSettled(
            $server,
            $driver,
            static function () use (&$acknowledged, &$failure): bool {
                return $acknowledged || $failure instanceof Throwable;
            },
            static fn (): string => httpResponse(200, 'OK', 'application/x-amz-json-1.0', $successBody),
        );
    } finally {
        if ($driver instanceof CanClose) {
            $driver->close();
        }
        fclose($server);
        $restoreEnv();
    }

    // --- Assert ---
    expect($requests)->toBe(1);
    expect($acknowledged)->toBeTrue();
    expect($failure)->toBeNull();
});

test('rejects Pub/Sub HTTP 400 exactly-once settlement responses as ApiException through the consumer HTTP stack', function (): void {
    // --- Arrange ---
    [$server, $address] = loopbackHttpServer();
    $previousEmulator = getenv('PUBSUB_EMULATOR_HOST');
    putenv("PUBSUB_EMULATOR_HOST=$address");
    config()->set('spoolrail.consumer.idle_wait_milliseconds', 10);
    config()->set('spoolrail.connections.pubsub', [
        'driver' => 'pubsub',
        'project_id' => 'warehouse',
    ]);

    $driver = Spoolrail::connection('pubsub')->consumerDriver();
    $acknowledged = false;
    $failure = null;
    $errorBody = json_encode([
        'error' => [
            'code' => 400,
            'message' => 'Some ackIds failed.',
            'status' => 'INVALID_ARGUMENT',
            'details' => [[
                '@type' => 'type.googleapis.com/google.rpc.ErrorInfo',
                'reason' => 'EXACTLY_ONCE_ACKID_FAILURE',
                'domain' => 'pubsub.googleapis.com',
                'metadata' => [
                    'ack-1' => 'PERMANENT_FAILURE_INVALID_ACK_ID',
                ],
            ]],
        ],
    ], JSON_THROW_ON_ERROR);

    try {
        // --- Act ---
        $driver->acknowledge(
            new Delivery('{}', new PubSubReceipt('projects/warehouse/subscriptions/orders', 'ack-1')),
            function () use (&$acknowledged): void {
                $acknowledged = true;
            },
            function (Throwable $exception) use (&$failure): void {
                $failure = $exception;
            },
        );

        $requests = driveLoopbackUntilSettled(
            $server,
            $driver,
            static function () use (&$acknowledged, &$failure): bool {
                return $acknowledged || $failure instanceof Throwable;
            },
            static fn (): string => httpResponse(400, 'Bad Request', 'application/json', $errorBody),
        );
    } finally {
        if ($driver instanceof CanClose) {
            $driver->close();
        }
        fclose($server);
        $previousEmulator === false
            ? putenv('PUBSUB_EMULATOR_HOST')
            : putenv("PUBSUB_EMULATOR_HOST=$previousEmulator");
    }

    // --- Assert ---
    expect($requests)->toBe(1);
    expect($acknowledged)->toBeFalse();
    expect($failure)->toBeInstanceOf(ApiException::class);
    expect($failure->getCode())->toBe(Code::INVALID_ARGUMENT);
    expect($failure->getReason())->toBe('EXACTLY_ONCE_ACKID_FAILURE');
    expect($failure->getErrorInfoMetadata())->toBe([
        'ack-1' => 'PERMANENT_FAILURE_INVALID_ACK_ID',
    ]);
});

/**
 * @return array{resource, string}
 */
function loopbackHttpServer(): array
{
    $server = stream_socket_server('tcp://127.0.0.1:0', $errorNumber, $errorMessage);

    if (! is_resource($server)) {
        throw new RuntimeException("Could not start loopback server: $errorMessage ($errorNumber)");
    }

    stream_set_blocking($server, false);
    $address = stream_socket_get_name($server, false);

    if (! is_string($address)) {
        fclose($server);

        throw new RuntimeException('Could not determine loopback server address.');
    }

    return [$server, $address];
}

/**
 * @param  resource  $server
 * @param  Driver<covariant mixed>  $driver
 * @param  Closure(): bool  $isSettled
 * @param  Closure(): string  $response
 */
function driveLoopbackUntilSettled(
    mixed $server,
    Driver $driver,
    Closure $isSettled,
    Closure $response,
    float $timeoutSeconds = 2.0,
): int {
    $requests = 0;
    /** @var array<int, array{socket: resource, buffer: string}> $connections */
    $connections = [];
    $deadline = microtime(true) + $timeoutSeconds;

    try {
        while (! $isSettled() && microtime(true) < $deadline) {
            if ($driver instanceof CanWaitForConsumerIo) {
                $driver->waitForConsumerIo();
            }

            while (is_resource($connection = @stream_socket_accept($server, 0))) {
                stream_set_blocking($connection, false);
                $connections[get_resource_id($connection)] = [
                    'socket' => $connection,
                    'buffer' => '',
                ];
            }

            foreach ($connections as $id => $entry) {
                $socket = $entry['socket'];
                $buffer = $entry['buffer'];

                while (is_string($chunk = fread($socket, 8_192)) && $chunk !== '') {
                    $buffer .= $chunk;
                }

                $connections[$id]['buffer'] = $buffer;

                if (loopbackHttpRequestComplete($buffer)) {
                    writeAllToSocket($socket, $response());
                    fclose($socket);
                    unset($connections[$id]);
                    $requests++;

                    continue;
                }

                if (feof($socket)) {
                    fclose($socket);
                    unset($connections[$id]);
                }
            }
        }
    } finally {
        foreach ($connections as $entry) {
            fclose($entry['socket']);
        }
    }

    return $requests;
}

function loopbackHttpRequestComplete(string $buffer): bool
{
    $headerEnd = strpos($buffer, "\r\n\r\n");

    if ($headerEnd === false) {
        return false;
    }

    $headers = substr($buffer, 0, $headerEnd);
    $contentLength = preg_match('/^content-length:\s*(\d+)\r?$/im', $headers, $matches) === 1
        ? (int) $matches[1]
        : 0;

    return strlen($buffer) >= $headerEnd + 4 + $contentLength;
}

/**
 * @param  resource  $socket
 */
function writeAllToSocket(mixed $socket, string $payload): void
{
    $remaining = $payload;

    while ($remaining !== '') {
        $written = fwrite($socket, $remaining);

        if ($written === false || $written === 0) {
            return;
        }

        $remaining = substr($remaining, $written);
    }
}

function httpResponse(int $status, string $reason, string $contentType, string $body): string
{
    $length = strlen($body);

    return "HTTP/1.1 $status $reason\r\n"
        ."Content-Type: $contentType\r\n"
        ."Content-Length: $length\r\n"
        ."Connection: close\r\n\r\n"
        .$body;
}

/**
 * @param  array<string, string|null>  $overrides
 * @return Closure(): void
 */
function overrideAwsEnvironment(array $overrides): Closure
{
    $previous = [];

    foreach ($overrides as $name => $value) {
        $previous[$name] = [
            'env' => getenv($name),
            'server_exists' => array_key_exists($name, $_SERVER),
            'server' => $_SERVER[$name] ?? null,
            'env_exists' => array_key_exists($name, $_ENV),
            'env_array' => $_ENV[$name] ?? null,
        ];

        if ($value === null) {
            putenv($name);
            unset($_SERVER[$name], $_ENV[$name]);
        } else {
            putenv("$name=$value");
            $_SERVER[$name] = $value;
            $_ENV[$name] = $value;
        }
    }

    return static function () use ($previous): void {
        foreach ($previous as $name => $state) {
            if ($state['env'] === false) {
                putenv($name);
            } else {
                putenv("$name={$state['env']}");
            }

            if ($state['server_exists']) {
                $_SERVER[$name] = $state['server'];
            } else {
                unset($_SERVER[$name]);
            }

            if ($state['env_exists']) {
                $_ENV[$name] = $state['env_array'];
            } else {
                unset($_ENV[$name]);
            }
        }
    };
}
