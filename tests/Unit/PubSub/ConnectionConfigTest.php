<?php

declare(strict_types=1);

use Google\ApiCore\ApiException;
use Google\Auth\Credentials\ServiceAccountCredentials;
use Google\Auth\FetchAuthTokenCache;
use Google\Auth\HttpHandler\Guzzle7HttpHandler;
use Google\Cloud\PubSub\PubSubClient;
use Google\Cloud\PubSub\V1\AcknowledgeRequest;
use Google\Cloud\PubSub\V1\Client\PublisherClient;
use Google\Cloud\PubSub\V1\Client\SubscriberClient;
use Google\Cloud\PubSub\V1\PullRequest;
use Google\Rpc\Code;
use GuzzleHttp\Client;
use GuzzleHttp\Handler\MockHandler;
use GuzzleHttp\Promise\Create;
use GuzzleHttp\Promise\PromiseInterface;
use GuzzleHttp\Psr7\Response;
use Psr\Http\Message\RequestInterface;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\PubSub\ConnectionConfig;

beforeEach(function (): void {
    $previousEmulator = getenv('PUBSUB_EMULATOR_HOST');
    $previousCredentials = getenv('GOOGLE_APPLICATION_CREDENTIALS');
    putenv('PUBSUB_EMULATOR_HOST');
    putenv('GOOGLE_APPLICATION_CREDENTIALS');

    $this->beforeApplicationDestroyed(static function () use ($previousEmulator, $previousCredentials): void {
        $previousEmulator === false ? putenv('PUBSUB_EMULATOR_HOST') : putenv("PUBSUB_EMULATOR_HOST=$previousEmulator");
        $previousCredentials === false ? putenv('GOOGLE_APPLICATION_CREDENTIALS') : putenv("GOOGLE_APPLICATION_CREDENTIALS=$previousCredentials");
    });
});

test('leaves authentication to ADC with Pub/Sub default scopes when credentials are not configured', function (): void {
    $config = new ConnectionConfig('pubsub', [
        'project_id' => 'spoolrail-production',
    ]);
    $options = $config->clientOptions();
    $singleAttemptOptions = $config->singleAttemptClientOptions();

    expect($options)->toMatchArray([
        'projectId' => 'spoolrail-production',
        'transport' => 'rest',
        'credentialsConfig' => [
            'defaultScopes' => PublisherClient::$serviceScopes,
        ],
    ]);
    expect($options)->not->toHaveKey('credentials');
    expect($singleAttemptOptions['credentialsConfig'])->toBe([
        'defaultScopes' => PublisherClient::$serviceScopes,
    ]);
    expect($singleAttemptOptions)->not->toHaveKey('credentials');
});

test('leaves Pub/Sub exactly-once delivery disabled by default', function (): void {
    $config = new ConnectionConfig('pubsub', [
        'project_id' => 'spoolrail-production',
    ]);

    expect($config->exactlyOnce())->toBeFalse();
});

test('defaults the Pub/Sub receive batch size to twenty-five', function (): void {
    $config = new ConnectionConfig('pubsub', [
        'project_id' => 'spoolrail-production',
    ]);

    expect($config->receiveBatchSize())->toBe(25);
});

test('accepts one thousand as the Pub/Sub receive batch size', function (): void {
    $config = new ConnectionConfig('pubsub', [
        'project_id' => 'spoolrail-production',
        'receive_batch_size' => 1_000,
    ]);

    expect($config->receiveBatchSize())->toBe(1_000);
});

test('defaults the Pub/Sub acknowledgment deadline to thirty seconds', function (): void {
    $config = new ConnectionConfig('pubsub', [
        'project_id' => 'spoolrail-production',
    ]);

    expect($config->acknowledgmentDeadline())->toBe(30);
});

test('defaults the Pub/Sub publish timeout to ten seconds', function (): void {
    $config = new ConnectionConfig('pubsub', [
        'project_id' => 'spoolrail-production',
    ]);

    expect($config->publishTimeout())->toBe(10);
});

test('accepts ten minutes as the Pub/Sub acknowledgment deadline', function (): void {
    $config = new ConnectionConfig('pubsub', [
        'project_id' => 'spoolrail-production',
        'acknowledgment_deadline' => 600,
    ]);

    expect($config->acknowledgmentDeadline())->toBe(600);
});

test('supplies configured service-account credentials to clients', function (): void {
    // --- Arrange ---
    $path = temporaryPubSubCredential(validPubSubServiceAccountCredential('credential-project'));

    try {
        // --- Act ---
        $config = new ConnectionConfig('pubsub', [
            'project_id' => 'resource-project',
            'credentials' => $path,
        ]);

        // --- Assert ---
        $options = $config->clientOptions();
        $credentials = $options['credentials'];

        expect($credentials)->toBeInstanceOf(FetchAuthTokenCache::class);
        expect($credentials->getFetcher())->toBeInstanceOf(ServiceAccountCredentials::class);
        expect($options)->not->toHaveKey('credentialsConfig');
        expect($config->singleAttemptClientOptions())->not->toHaveKey('credentialsConfig');
    } finally {
        unlink($path);
    }
});

test('loads inline JSON and base64 service-account credentials for production clients', function (string $credentials): void {
    // --- Arrange ---
    $publisherHandler = new MockHandler([new Response(200, [], '{"messageIds":["inline-message"]}')]);
    $authHttpHandler = static fn (): never => throw new RuntimeException('Unexpected OAuth2 token exchange.');

    $config = new ConnectionConfig('production', [
        'project_id' => 'warehouse',
        'endpoint' => 'europe-west1-pubsub.googleapis.com:443',
        'credentials' => $credentials,
    ]);
    $publisher = new PubSubClient([
        ...$config->singleAttemptClientOptions(),
        'credentialsConfig' => ['authHttpHandler' => $authHttpHandler],
        'transportConfig' => ['rest' => ['httpHandler' => $publisherHandler]],
    ]);

    // --- Act ---
    $publisher->topic('orders')->publish(['data' => 'order-created']);

    // --- Assert ---
    expect($config->clientOptions()['credentials'])->toBeInstanceOf(FetchAuthTokenCache::class);
    expect($config->clientOptions())->not->toHaveKey('credentialsConfig');
    expect($publisherHandler->getLastRequest()?->getHeaderLine('Authorization'))->toStartWith('Bearer ');
})->with([
    'inline JSON' => fn (): string => '  '.json_encode(validPubSubServiceAccountCredential(), JSON_THROW_ON_ERROR),
    'base64 JSON' => fn (): string => " \nbase64:".chunk_split(
        base64_encode(json_encode(validPubSubServiceAccountCredential(), JSON_THROW_ON_ERROR)),
        64,
        "\n",
    ),
]);

test('routes publishing and consumption through the CI emulator without authentication', function (): void {
    // --- Arrange ---
    putenv('PUBSUB_EMULATOR_HOST=pubsub:8085');
    $publisherHandler = new MockHandler([new Response(200, [], '{"messageIds":["local-message"]}')]);
    $subscriberHandler = new MockHandler([new Response(200, [], '{}')]);

    $config = new ConnectionConfig('pubsub', ['project_id' => 'warehouse']);
    $publisher = new PubSubClient([
        ...$config->singleAttemptClientOptions(),
        'transportConfig' => ['rest' => ['httpHandler' => $publisherHandler]],
    ]);
    $subscriber = new SubscriberClient($config->subscriberClientOptions($subscriberHandler));

    // --- Act ---
    $publisher->topic('orders')->publish(['data' => 'order-created']);
    $subscriber->pull(new PullRequest([
        'subscription' => 'projects/warehouse/subscriptions/orders',
        'max_messages' => 1,
    ]));

    // --- Assert ---
    expect((string) $publisherHandler->getLastRequest()?->getUri()->withQuery(''))
        ->toBe('http://pubsub:8085/v1/projects/warehouse/topics/orders:publish');
    expect((string) $subscriberHandler->getLastRequest()?->getUri()->withQuery(''))
        ->toBe('http://pubsub:8085/v1/projects/warehouse/subscriptions/orders:pull');
    expect($publisherHandler->getLastRequest()?->hasHeader('Authorization'))->toBeFalse();
    expect($subscriberHandler->getLastRequest()?->hasHeader('Authorization'))->toBeFalse();
    expect($config->clientOptions())->not->toHaveKey('credentialsConfig');
    expect($config->singleAttemptClientOptions())->not->toHaveKey('credentialsConfig');
});

test('requests Pub/Sub default scopes when publishing with Workload Identity Federation ADC', function (): void {
    // --- Arrange ---
    $subjectTokenPath = tempnam(sys_get_temp_dir(), 'spoolrail-pubsub-subject-');
    file_put_contents($subjectTokenPath, 'oidc-subject-token');
    $impersonationUrl = 'https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/worker@warehouse.iam.gserviceaccount.com:generateAccessToken';
    $credentialsPath = temporaryPubSubCredential([
        'type' => 'external_account',
        'audience' => '//iam.googleapis.com/projects/123456789/locations/global/workloadIdentityPools/ci/providers/github',
        'subject_token_type' => 'urn:ietf:params:oauth:token-type:jwt',
        'token_url' => 'https://sts.googleapis.com/v1/token',
        'service_account_impersonation_url' => $impersonationUrl,
        'credential_source' => [
            'file' => $subjectTokenPath,
        ],
    ]);
    putenv("GOOGLE_APPLICATION_CREDENTIALS=$credentialsPath");

    $authRequests = [];
    $authHttpHandler = static function (RequestInterface $request) use (&$authRequests, $impersonationUrl): Response {
        $authRequests[] = $request;

        if ((string) $request->getUri() === 'https://sts.googleapis.com/v1/token') {
            return new Response(200, ['Content-Type' => 'application/json'], json_encode([
                'access_token' => 'sts-access-token',
                'expires_in' => 3600,
                'token_type' => 'Bearer',
            ], JSON_THROW_ON_ERROR));
        }

        if ((string) $request->getUri() === $impersonationUrl) {
            return new Response(200, ['Content-Type' => 'application/json'], json_encode([
                'accessToken' => 'impersonated-access-token',
                'expireTime' => gmdate('Y-m-d\TH:i:s\Z', time() + 3600),
            ], JSON_THROW_ON_ERROR));
        }

        throw new RuntimeException("Unexpected auth request to {$request->getUri()}.");
    };
    $publisherHandler = new MockHandler([new Response(200, [], '{"messageIds":["wif-message"]}')]);

    try {
        $config = new ConnectionConfig('production', [
            'project_id' => 'warehouse',
        ]);
        $options = $config->singleAttemptClientOptions();
        $publisher = new PubSubClient([
            ...$options,
            'credentialsConfig' => [
                ...($options['credentialsConfig'] ?? []),
                'authHttpHandler' => $authHttpHandler,
            ],
            'transportConfig' => ['rest' => ['httpHandler' => $publisherHandler]],
        ]);

        // --- Act ---
        $publisher->topic('orders')->publish(['data' => 'order-created']);

        // --- Assert ---
        expect($authRequests)->toHaveCount(2);
        parse_str((string) $authRequests[0]->getBody(), $stsBody);
        $impersonationBody = json_decode((string) $authRequests[1]->getBody(), true, flags: JSON_THROW_ON_ERROR);

        expect($stsBody['scope'] ?? null)->toBe(implode(' ', PublisherClient::$serviceScopes));
        expect($impersonationBody['scope'] ?? null)->toBe(PublisherClient::$serviceScopes);
        expect($publisherHandler->getLastRequest()?->getHeaderLine('Authorization'))->toBe('Bearer impersonated-access-token');
    } finally {
        unlink($credentialsPath);
        unlink($subjectTokenPath);
    }
});

test('signs scoped JWTs for ADC service accounts using a locational endpoint', function (): void {
    // --- Arrange ---
    openssl_pkey_export(openssl_pkey_new(['private_key_bits' => 2048]), $privateKey);
    $credentialsPath = temporaryPubSubCredential([
        'type' => 'service_account',
        'client_email' => 'worker@warehouse.iam.gserviceaccount.com',
        'private_key' => $privateKey,
    ]);
    putenv("GOOGLE_APPLICATION_CREDENTIALS=$credentialsPath");

    $publisherHandler = new MockHandler([new Response(200, [], '{"messageIds":["regional-message"]}')]);
    $authHttpHandler = static fn (): never => throw new RuntimeException('Unexpected OAuth2 token exchange.');

    try {
        $config = new ConnectionConfig('production', [
            'project_id' => 'warehouse',
            'endpoint' => 'europe-west1-pubsub.googleapis.com:443',
        ]);
        $options = $config->singleAttemptClientOptions();
        $publisher = new PubSubClient([
            ...$options,
            'credentialsConfig' => [
                ...($options['credentialsConfig'] ?? []),
                'authHttpHandler' => $authHttpHandler,
            ],
            'transportConfig' => ['rest' => ['httpHandler' => $publisherHandler]],
        ]);

        // --- Act ---
        $publisher->topic('orders')->publish(['data' => 'order-created']);

        // --- Assert ---
        $authorization = $publisherHandler->getLastRequest()?->getHeaderLine('Authorization');
        expect($authorization)->toStartWith('Bearer ');
        $jwtPayload = explode('.', substr((string) $authorization, 7))[1];
        $claims = json_decode(
            (string) base64_decode(strtr($jwtPayload, '-_', '+/'), true),
            true,
            flags: JSON_THROW_ON_ERROR,
        );

        expect($claims['scope'] ?? null)->toBe(implode(' ', PublisherClient::$serviceScopes));
        expect($claims)->not->toHaveKey('aud');
    } finally {
        unlink($credentialsPath);
    }
});

test('preserves authenticated HTTPS requests for production clients', function (): void {
    // --- Arrange ---
    putenv('PUBSUB_EMULATOR_HOST=');
    openssl_pkey_export(openssl_pkey_new(['private_key_bits' => 2048]), $privateKey);
    $path = temporaryPubSubCredential([
        'type' => 'service_account',
        'client_email' => 'worker@warehouse.iam.gserviceaccount.com',
        'private_key' => $privateKey,
    ]);
    $publisherHandler = new MockHandler([
        new Response(200, [], '{"messageIds":["production-message-1"]}'),
        new Response(200, [], '{"messageIds":["production-message-2"]}'),
    ]);
    $subscriberHandler = new MockHandler([new Response(200, [], '{}')]);
    $authHttpHandler = static fn (): never => throw new RuntimeException('Unexpected OAuth2 token exchange.');
    $authOptions = [
        'authHttpHandler' => $authHttpHandler,
    ];

    try {
        $config = new ConnectionConfig('production', [
            'project_id' => 'warehouse',
            'endpoint' => 'europe-west1-pubsub.googleapis.com:443',
            'credentials' => $path,
        ]);

        $publisher = new PubSubClient([
            ...$config->singleAttemptClientOptions(),
            'credentialsConfig' => $authOptions,
            'transportConfig' => ['rest' => ['httpHandler' => $publisherHandler]],
        ]);
        $subscriber = new SubscriberClient([
            ...$config->subscriberClientOptions($subscriberHandler),
            'credentialsConfig' => $authOptions,
        ]);

        // --- Act ---
        $publisher->topic('orders')->publish(['data' => 'order-created-1']);
        $firstPublishAuth = $publisherHandler->getLastRequest()?->getHeaderLine('Authorization');
        $publisher->topic('orders')->publish(['data' => 'order-created-2']);
        $secondPublishAuth = $publisherHandler->getLastRequest()?->getHeaderLine('Authorization');
        $subscriber->pull(new PullRequest([
            'subscription' => 'projects/warehouse/subscriptions/orders',
            'max_messages' => 1,
        ]));

        // --- Assert ---
        expect((string) $publisherHandler->getLastRequest()?->getUri()->withQuery(''))
            ->toBe('https://europe-west1-pubsub.googleapis.com/v1/projects/warehouse/topics/orders:publish');
        expect((string) $subscriberHandler->getLastRequest()?->getUri()->withQuery(''))
            ->toBe('https://europe-west1-pubsub.googleapis.com/v1/projects/warehouse/subscriptions/orders:pull');
        expect($firstPublishAuth)->toStartWith('Bearer ');
        expect($secondPublishAuth)->toBe($firstPublishAuth);
        expect($subscriberHandler->getLastRequest()?->getHeaderLine('Authorization'))->toBe($firstPublishAuth);
    } finally {
        unlink($path);
    }
});

test('rejects emulator routing alongside an explicit production endpoint', function (): void {
    // --- Arrange ---
    putenv('PUBSUB_EMULATOR_HOST=pubsub:8085');

    // --- Act & Assert ---
    expect(fn (): ConnectionConfig => new ConnectionConfig('production', [
        'project_id' => 'warehouse-production',
        'endpoint' => 'europe-west1-pubsub.googleapis.com:443',
    ]))->toThrow(ConfigurationException::class, '[endpoint] cannot be configured together with PUBSUB_EMULATOR_HOST');
});

test('rejects emulator routing before loading explicit credentials', function (string $credentials): void {
    // --- Arrange ---
    putenv('PUBSUB_EMULATOR_HOST=pubsub:8085');

    // --- Act & Assert ---
    expect(fn (): ConnectionConfig => new ConnectionConfig('production', [
        'project_id' => 'warehouse-production',
        'credentials' => $credentials,
    ]))->toThrow(ConfigurationException::class, '[credentials] cannot be configured together with PUBSUB_EMULATOR_HOST');
})->with([
    'file path' => ['/not-mounted/production-credentials.json'],
    'inline JSON' => ['{'],
    'base64' => ['base64:!!!'],
]);

test('rejects emulator conflicts introduced after configuration construction', function (): void {
    // --- Arrange ---
    $config = new ConnectionConfig('production', [
        'project_id' => 'warehouse',
        'endpoint' => 'europe-west1-pubsub.googleapis.com:443',
    ]);
    putenv('PUBSUB_EMULATOR_HOST=pubsub:8085');

    // --- Act & Assert ---
    expect(fn (): array => $config->singleAttemptClientOptions())
        ->toThrow(ConfigurationException::class, '[endpoint] cannot be configured together with PUBSUB_EMULATOR_HOST');
    expect(fn (): array => $config->subscriberClientOptions(new MockHandler))
        ->toThrow(ConfigurationException::class, '[endpoint] cannot be configured together with PUBSUB_EMULATOR_HOST');
});

test('rejects a malformed emulator address instead of falling back to production', function (string $host): void {
    // --- Arrange ---
    putenv("PUBSUB_EMULATOR_HOST=$host");

    // --- Act & Assert ---
    expect(fn (): ConnectionConfig => new ConnectionConfig('pubsub', ['project_id' => 'warehouse']))
        ->toThrow(ConfigurationException::class, '[PUBSUB_EMULATOR_HOST]');
})->with([' ', '0', 'http://pubsub:8085', 'pubsub:8085/path', 'pubsub:0', 'pubsub:65536', '[::1]:8085']);

test('rejects HTTP 400 exactly-once acknowledgment responses as ApiException with ErrorInfo metadata', function (): void {
    // --- Arrange ---
    putenv('PUBSUB_EMULATOR_HOST=pubsub:8085');
    $handler = new MockHandler([
        new Response(
            400,
            ['Content-Type' => 'application/json'],
            json_encode([
                'error' => [
                    'code' => 400,
                    'message' => 'Some ackIds failed.',
                    'status' => 'INVALID_ARGUMENT',
                    'details' => [[
                        '@type' => 'type.googleapis.com/google.rpc.ErrorInfo',
                        'reason' => 'EXACTLY_ONCE_ACKID_FAILURE',
                        'domain' => 'pubsub.googleapis.com',
                        'metadata' => [
                            'ack-1' => 'TRANSIENT_FAILURE_UNAVAILABLE',
                            'ack-2' => 'PERMANENT_FAILURE_INVALID_ACK_ID',
                        ],
                    ]],
                ],
            ], JSON_THROW_ON_ERROR),
        ),
    ]);
    $config = new ConnectionConfig('pubsub', ['project_id' => 'warehouse']);
    $subscriber = new SubscriberClient($config->subscriberClientOptions($handler));

    // --- Act ---
    $caught = null;

    try {
        $subscriber->acknowledgeAsync(
            AcknowledgeRequest::build('projects/warehouse/subscriptions/orders', ['ack-1', 'ack-2', 'ack-3']),
        )->wait();
    } catch (ApiException $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught)->toBeInstanceOf(ApiException::class);
    expect($caught->getCode())->toBe(Code::INVALID_ARGUMENT);
    expect($caught->getReason())->toBe('EXACTLY_ONCE_ACKID_FAILURE');
    expect($caught->getErrorInfoMetadata())->toBe([
        'ack-1' => 'TRANSIENT_FAILURE_UNAVAILABLE',
        'ack-2' => 'PERMANENT_FAILURE_INVALID_ACK_ID',
    ]);
});

test('rejects HTTP 503 subscriber responses as ApiException instead of returning empty pull results', function (): void {
    // --- Arrange ---
    putenv('PUBSUB_EMULATOR_HOST=pubsub:8085');
    $handler = new MockHandler([
        new Response(
            503,
            ['Content-Type' => 'application/json'],
            json_encode([
                'error' => [
                    'code' => 503,
                    'message' => 'Pub/Sub is temporarily unavailable.',
                    'status' => 'UNAVAILABLE',
                ],
            ], JSON_THROW_ON_ERROR),
        ),
    ]);
    $config = new ConnectionConfig('pubsub', ['project_id' => 'warehouse']);
    $subscriber = new SubscriberClient($config->subscriberClientOptions($handler));

    // --- Act ---
    $caught = null;

    try {
        $subscriber->pullAsync(
            PullRequest::buildFromSubscriptionMaxMessages('projects/warehouse/subscriptions/orders', 10),
        )->wait();
    } catch (ApiException $exception) {
        $caught = $exception;
    }

    // --- Assert ---
    expect($caught)->toBeInstanceOf(ApiException::class);
    expect($caught->getCode())->toBe(Code::UNAVAILABLE);
});

test('disables SDK retries only for single-attempt clients', function (): void {
    $config = new ConnectionConfig('pubsub', [
        'project_id' => 'spoolrail-production',
    ]);

    expect($config->clientOptions())->not->toHaveKey('disableRetries');
    expect($config->singleAttemptClientOptions()['disableRetries'])->toBeTrue();
});

test('rejects an explicit credential instead of falling back to ADC', function (string $contents, string $message): void {
    // --- Arrange ---
    $path = tempnam(sys_get_temp_dir(), 'spoolrail-pubsub-');
    file_put_contents($path, $contents);

    try {
        // --- Act & Assert ---
        expect(fn (): ConnectionConfig => new ConnectionConfig('pubsub', [
            'project_id' => 'spoolrail-production',
            'credentials' => $path,
        ]))->toThrow(ConfigurationException::class, $message);
    } finally {
        unlink($path);
    }
})->with([
    'invalid JSON' => ['{', 'must contain valid JSON'],
    'different credential type' => [json_encode(['type' => 'external_account'], JSON_THROW_ON_ERROR), 'must contain a service-account credential'],
    'incomplete service account' => [json_encode(['type' => 'service_account'], JSON_THROW_ON_ERROR), 'must contain a valid service-account credential'],
]);

test('accepts canonical base-10 integer strings for Pub/Sub numeric settings', function (): void {
    $config = new ConnectionConfig('pubsub', [
        'project_id' => 'spoolrail-production',
        'receive_batch_size' => '50',
        'acknowledgment_deadline' => '45',
        'connection_timeout' => '7',
        'publish_timeout' => '15',
    ]);

    expect($config->receiveBatchSize())->toBe(50);
    expect($config->acknowledgmentDeadline())->toBe(45);
    expect($config->connectionTimeout())->toBe(7);
    expect($config->publishTimeout())->toBe(15);
});

test('preserves the underlying cause when parsing or loading explicit credentials fails', function (string $contents, string $message): void {
    // --- Arrange ---
    $path = tempnam(sys_get_temp_dir(), 'spoolrail-pubsub-');
    file_put_contents($path, $contents);

    try {
        // --- Act & Assert ---
        expect(fn (): ConnectionConfig => new ConnectionConfig('pubsub', [
            'project_id' => 'spoolrail-production',
            'credentials' => $path,
        ]))->toThrow(function (ConfigurationException $exception) use ($message): void {
            expect($exception->getMessage())->toContain($message);
            expect($exception->getPrevious())->toBeInstanceOf(Throwable::class);
        });
    } finally {
        unlink($path);
    }
})->with([
    'invalid JSON' => ['{', 'must contain valid JSON'],
    'incomplete service account' => [json_encode(['type' => 'service_account'], JSON_THROW_ON_ERROR), 'must contain a valid service-account credential'],
]);

test('rejects invalid inline or base64 credentials instead of falling back to ADC', function (string $credentials, string $message): void {
    expect(fn (): ConnectionConfig => new ConnectionConfig('pubsub', [
        'project_id' => 'spoolrail-production',
        'credentials' => $credentials,
    ]))->toThrow(ConfigurationException::class, $message);
})->with([
    'empty base64 payload' => ['base64:', 'must contain valid base64'],
    'whitespace base64 payload' => ['base64:   ', 'must contain valid base64'],
    'padding-only base64 payload' => ['base64:====', 'must contain valid base64'],
    'invalid base64' => ['base64:!!!', 'must contain valid base64'],
    'base64 invalid JSON' => ['base64:'.base64_encode('{'), 'must contain valid JSON'],
    'invalid inline JSON' => ['{', 'must contain valid JSON'],
    'inline non-service-account credential' => [json_encode(['type' => 'external_account'], JSON_THROW_ON_ERROR), 'must contain a service-account credential'],
    'base64 non-service-account credential' => ['base64:'.base64_encode(json_encode(['type' => 'external_account'], JSON_THROW_ON_ERROR)), 'must contain a service-account credential'],
]);

test('rejects service-account credentials with an invalid client email', function (mixed $clientEmail): void {
    // --- Arrange ---
    $credential = [
        ...validPubSubServiceAccountCredential(),
        'client_email' => $clientEmail,
    ];

    // --- Act & Assert ---
    expect(fn (): ConnectionConfig => new ConnectionConfig('pubsub', [
        'project_id' => 'spoolrail-production',
        'credentials' => json_encode($credential, JSON_THROW_ON_ERROR),
    ]))->toThrow(ConfigurationException::class, 'must contain a valid service-account credential');
})->with([
    'null' => [null],
    'empty string' => [''],
    'whitespace' => ['   '],
    'non-string' => [['bot@warehouse.iam.gserviceaccount.com']],
]);

test('rejects service-account credentials with an invalid private key and clears OpenSSL errors', function (mixed $privateKey): void {
    // --- Arrange ---
    $credential = [
        ...validPubSubServiceAccountCredential(),
        'private_key' => $privateKey,
    ];

    while (openssl_error_string() !== false) {
    }

    // --- Act & Assert ---
    expect(fn (): ConnectionConfig => new ConnectionConfig('pubsub', [
        'project_id' => 'spoolrail-production',
        'credentials' => json_encode($credential, JSON_THROW_ON_ERROR),
    ]))->toThrow(ConfigurationException::class, 'must contain a valid service-account private key');

    expect(openssl_error_string())->toBeFalse();
})->with([
    'double-escaped newlines' => fn (): string => str_replace("\n", '\\n', validPubSubPrivateKey()),
    'flattened to spaces' => fn (): string => trim(str_replace("\n", ' ', validPubSubPrivateKey())),
    'short RSA key' => function (): string {
        openssl_pkey_export(openssl_pkey_new(['private_key_bits' => 1_024]), $key);

        return $key;
    },
    'elliptic-curve key' => function (): string {
        openssl_pkey_export(openssl_pkey_new([
            'private_key_type' => OPENSSL_KEYTYPE_EC,
            'curve_name' => 'prime256v1',
        ]), $key);

        return $key;
    },
    'passphrase-protected key' => function (): string {
        openssl_pkey_export(openssl_pkey_new(['private_key_bits' => 2_048]), $key, 'secret');

        return $key;
    },
    'non-string' => [123],
]);

test('rejects a file URI in the service-account private key field', function (): void {
    // --- Arrange ---
    $keyPath = tempnam(sys_get_temp_dir(), 'spoolrail-pubsub-key-');
    file_put_contents($keyPath, validPubSubPrivateKey());
    $credential = [
        ...validPubSubServiceAccountCredential(),
        'private_key' => "file://$keyPath",
    ];

    try {
        // --- Act & Assert ---
        expect(fn (): ConnectionConfig => new ConnectionConfig('pubsub', [
            'project_id' => 'spoolrail-production',
            'credentials' => json_encode($credential, JSON_THROW_ON_ERROR),
        ]))->toThrow(ConfigurationException::class, 'must contain a valid service-account private key');
    } finally {
        unlink($keyPath);
    }
});

test('rejects invalid connection settings', function (array $changes, string $message): void {
    expect(fn (): ConnectionConfig => new ConnectionConfig('pubsub', [
        'project_id' => 'spoolrail-production',
        ...$changes,
    ]))->toThrow(ConfigurationException::class, $message);
})->with([
    'project ID' => [['project_id' => ''], 'must be a non-empty string'],
    'endpoint URL' => [['endpoint' => 'https://pubsub.googleapis.com'], 'must be a hostname with an optional port'],
    'endpoint port' => [['endpoint' => 'pubsub.googleapis.com:65536'], 'must be a hostname with an optional port'],
    'message ordering' => [['message_ordering' => 'true'], 'must be a boolean'],
    'exactly once' => [['exactly_once' => 1], 'must be a boolean'],
    'non-canonical receive batch size' => [['receive_batch_size' => '+1'], 'must be an integer from 1 through 1000'],
    'boolean receive batch size' => [['receive_batch_size' => true], 'must be an integer from 1 through 1000'],
    'receive batch size below minimum' => [['receive_batch_size' => 0], 'must be an integer from 1 through 1000'],
    'receive batch size above maximum' => [['receive_batch_size' => 1_001], 'must be an integer from 1 through 1000'],
    'non-canonical acknowledgment deadline' => [['acknowledgment_deadline' => ' 30 '], 'must be an integer from 10 through 600'],
    'acknowledgment deadline below minimum' => [['acknowledgment_deadline' => 9], 'must be an integer from 10 through 600'],
    'acknowledgment deadline above maximum' => [['acknowledgment_deadline' => 601], 'must be an integer from 10 through 600'],
    'non-canonical connection timeout' => [['connection_timeout' => ' 3 '], 'must be a positive integer'],
    'boolean connection timeout' => [['connection_timeout' => true], 'must be a positive integer'],
    'zero connection timeout' => [['connection_timeout' => 0], 'must be a positive integer'],
    'zero publish timeout' => [['publish_timeout' => 0], 'must be a positive integer'],
    'missing credential file' => [['credentials' => '/missing/spoolrail-pubsub.json'], 'must identify a readable JSON file, contain a JSON object, or use a base64: prefix'],
]);

test('configures the Pub/Sub connect timeout on subscriber HTTP requests', function (array $overrides, int $expectedTimeout): void {
    // --- Arrange ---
    putenv('PUBSUB_EMULATOR_HOST=pubsub:8085');
    $capturedOptions = null;
    $handler = static function (RequestInterface $request, array $options) use (&$capturedOptions): PromiseInterface {
        $capturedOptions = $options;

        return Create::promiseFor(new Response(200, [], '{}'));
    };
    $config = new ConnectionConfig('pubsub', [
        'project_id' => 'warehouse',
        ...$overrides,
    ]);
    $subscriber = new SubscriberClient($config->subscriberClientOptions($handler));

    // --- Act ---
    $subscriber->pull(new PullRequest([
        'subscription' => 'projects/warehouse/subscriptions/orders',
        'max_messages' => 1,
    ]));

    // --- Assert ---
    expect($capturedOptions)->toBeArray();
    expect($capturedOptions)->toHaveKey('connect_timeout', $expectedTimeout);
})->with([
    'default' => [[], 3],
    'configured' => [['connection_timeout' => 7], 7],
]);

test('configures the Pub/Sub connect timeout on publish and topology HTTP clients', function (): void {
    // --- Arrange ---
    $config = new ConnectionConfig('pubsub', [
        'project_id' => 'warehouse',
        'connection_timeout' => 7,
    ]);

    // --- Act ---
    $options = $config->clientOptions();
    $singleAttemptOptions = $config->singleAttemptClientOptions();

    // --- Assert ---
    foreach ([$options, $singleAttemptOptions] as $resolvedOptions) {
        $httpHandler = $resolvedOptions['transportConfig']['rest']['httpHandler'] ?? null;

        expect($httpHandler)->toBeArray()->toBeCallable();
        expect($httpHandler[0] ?? null)->toBeInstanceOf(Guzzle7HttpHandler::class);

        $client = null;
        for ($reflection = new ReflectionObject($httpHandler[0]); $reflection !== false; $reflection = $reflection->getParentClass()) {
            if ($reflection->hasProperty('client')) {
                $client = $reflection->getProperty('client')->getValue($httpHandler[0]);

                break;
            }
        }

        expect($client)->toBeInstanceOf(Client::class);
        expect($client->getConfig('connect_timeout'))->toBe(7);
    }
});

/**
 * @param  array<string, mixed>  $credential
 */
function temporaryPubSubCredential(array $credential): string
{
    $path = tempnam(sys_get_temp_dir(), 'spoolrail-pubsub-');
    file_put_contents($path, json_encode($credential, JSON_THROW_ON_ERROR));

    return $path;
}

function validPubSubPrivateKey(): string
{
    static $privateKey = null;

    if ($privateKey === null) {
        openssl_pkey_export(openssl_pkey_new(['private_key_bits' => 2_048]), $privateKey);
    }

    return $privateKey;
}

/**
 * @return array<string, mixed>
 */
function validPubSubServiceAccountCredential(string $projectId = 'warehouse'): array
{
    return [
        'type' => 'service_account',
        'project_id' => $projectId,
        'client_email' => "spoolrail@$projectId.iam.gserviceaccount.com",
        'private_key' => validPubSubPrivateKey(),
    ];
}
