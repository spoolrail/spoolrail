<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\PubSub;

use Google\ApiCore\InsecureCredentialsWrapper;
use Google\Auth\Cache\MemoryCacheItemPool;
use Google\Auth\Credentials\ServiceAccountCredentials;
use Google\Auth\FetchAuthTokenCache;
use Google\Auth\HttpHandler\Guzzle7HttpHandler;
use Google\Cloud\PubSub\V1\Client\PublisherClient;
use GuzzleHttp\Client;
use GuzzleHttp\HandlerStack;
use GuzzleHttp\Promise\PromiseInterface;
use JsonException;
use Psr\Http\Message\RequestInterface;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Support\ConfigValue;
use Throwable;

readonly class ConnectionConfig
{
    private const string PUBSUB_SCOPE = 'https://www.googleapis.com/auth/pubsub';

    private const string BASE64_CREDENTIAL_PREFIX = 'base64:';

    private const int MINIMUM_RSA_KEY_BITS = 2_048;

    private ?FetchAuthTokenCache $credentials;

    /**
     * @param  array<array-key, mixed>  $config
     */
    public function __construct(
        public string $connectionName,
        private array $config,
    ) {
        $this->projectId();
        $this->endpoint();
        $this->emulatorEndpoint();
        $this->messageOrdering();
        $this->exactlyOnce();
        $this->receiveBatchSize();
        $this->acknowledgmentDeadline();
        $this->connectionTimeout();
        $this->publishTimeout();
        $this->credentials = $this->resolveCredentials();
    }

    public function projectId(): string
    {
        return $this->requiredString('project_id', 'must be a non-empty string');
    }

    public function endpoint(): ?string
    {
        $endpoint = $this->optionalString('endpoint');

        if ($endpoint === null) {
            return null;
        }

        if (
            preg_match('/\A[A-Za-z0-9.-]+(?::\d{1,5})?\z/', $endpoint) !== 1
            || parse_url("https://$endpoint") === false
        ) {
            $this->rejectEndpoint();
        }

        return $endpoint;
    }

    public function messageOrdering(): bool
    {
        return $this->boolean('message_ordering', true);
    }

    public function exactlyOnce(): bool
    {
        return $this->boolean('exactly_once', false);
    }

    public function receiveBatchSize(): int
    {
        $value = ConfigValue::parseInt($this->config['receive_batch_size'] ?? 25);

        if ($value === null || $value < 1 || $value > 1_000) {
            $this->reject('receive_batch_size', 'must be an integer from 1 through 1000');
        }

        return $value;
    }

    public function acknowledgmentDeadline(): int
    {
        $value = ConfigValue::parseInt($this->config['acknowledgment_deadline'] ?? 30);

        if ($value === null || $value < 10 || $value > 600) {
            $this->reject('acknowledgment_deadline', 'must be an integer from 10 through 600');
        }

        return $value;
    }

    public function connectionTimeout(): int
    {
        return $this->positiveInteger('connection_timeout', 3);
    }

    public function publishTimeout(): int
    {
        return $this->positiveInteger('publish_timeout', 10);
    }

    /**
     * @return array<string, mixed>
     */
    public function clientOptions(): array
    {
        $options = $this->transportOptions();

        if (! array_key_exists('credentials', $options)) {
            $options['credentialsConfig'] = [
                'defaultScopes' => PublisherClient::$serviceScopes,
            ];
        }

        return [
            'projectId' => $this->projectId(),
            ...$options,
            'emulatorHost' => $options['hasEmulator'] ? $options['apiEndpoint'] : null,
            'transportConfig' => $this->restTransportConfig(),
        ];
    }

    /**
     * @return array<string, mixed>
     */
    public function singleAttemptClientOptions(): array
    {
        return [
            ...$this->clientOptions(),
            'disableRetries' => true,
        ];
    }

    /**
     * @param  callable(RequestInterface, array<array-key, mixed>): PromiseInterface  $httpHandler
     * @return array<string, mixed>
     */
    public function subscriberClientOptions(callable $httpHandler): array
    {
        return [
            ...$this->transportOptions(),
            'disableRetries' => true,
            'transportConfig' => $this->restTransportConfig($httpHandler),
        ];
    }

    /**
     * @param  (callable(RequestInterface, array<array-key, mixed>): PromiseInterface)|null  $httpHandler
     * @return array{rest: array{httpHandler: array{0: Guzzle7HttpHandler, 1: 'async'}}}
     */
    private function restTransportConfig(?callable $httpHandler = null): array
    {
        $options = [
            'connect_timeout' => $this->connectionTimeout(),
        ];

        if ($httpHandler !== null) {
            $options['handler'] = HandlerStack::create($httpHandler);
        }

        return [
            'rest' => [
                'httpHandler' => [new Guzzle7HttpHandler(new Client($options)), 'async'],
            ],
        ];
    }

    /**
     * @return array<string, mixed>
     */
    private function transportOptions(): array
    {
        $emulator = $this->emulatorEndpoint();
        $options = [
            'transport' => 'rest',
            'hasEmulator' => $emulator !== null,
        ];

        if (($endpoint = $emulator ?? $this->endpoint()) !== null) {
            $options['apiEndpoint'] = $endpoint;
        }

        if ($emulator !== null) {
            $options['credentials'] = new InsecureCredentialsWrapper;
        } elseif ($this->credentials instanceof FetchAuthTokenCache) {
            $options['credentials'] = $this->credentials;
        }

        return $options;
    }

    private function emulatorEndpoint(): ?string
    {
        $emulator = getenv('PUBSUB_EMULATOR_HOST');

        if ($emulator === false || $emulator === '') {
            return null;
        }

        if (
            preg_match('/\A([A-Za-z0-9.-]+):(\d{1,5})\z/', $emulator, $parts) !== 1
            || filter_var($parts[1], FILTER_VALIDATE_DOMAIN, FILTER_FLAG_HOSTNAME) === false
            || (int) $parts[2] < 1
            || (int) $parts[2] > 65_535
        ) {
            $this->reject('PUBSUB_EMULATOR_HOST', 'must be a hostname or IPv4 address with a port from 1 through 65535');
        }

        foreach (['endpoint', 'credentials'] as $setting) {
            if ($this->optionalString($setting) !== null) {
                $this->reject($setting, 'cannot be configured together with PUBSUB_EMULATOR_HOST');
            }
        }

        return $emulator;
    }

    private function resolveCredentials(): ?FetchAuthTokenCache
    {
        $source = $this->optionalString('credentials');

        if ($source === null) {
            return null;
        }

        $credential = $this->decodeCredentialJson($this->credentialContents($source));

        if (! is_array($credential) || ($credential['type'] ?? null) !== 'service_account') {
            $this->reject('credentials', 'must contain a service-account credential');
        }

        try {
            $credentials = new ServiceAccountCredentials(self::PUBSUB_SCOPE, $credential);
            $credentials->useJwtAccessWithScope();
        } catch (Throwable $exception) {
            $this->reject('credentials', 'must contain a valid service-account credential', $exception);
        }

        $this->assertValidServiceAccountCredential($credential);

        return new FetchAuthTokenCache($credentials, [], new MemoryCacheItemPool);
    }

    private function credentialContents(string $source): string
    {
        $trimmed = ltrim($source);

        if (str_starts_with($trimmed, self::BASE64_CREDENTIAL_PREFIX)) {
            return $this->decodeBase64Credentials(substr($trimmed, strlen(self::BASE64_CREDENTIAL_PREFIX)));
        }

        if (str_starts_with($trimmed, '{')) {
            return $trimmed;
        }

        return $this->readCredentialFile($source);
    }

    private function decodeBase64Credentials(string $encoded): string
    {
        if (trim($encoded) === '') {
            $this->reject('credentials', 'must contain valid base64');
        }

        $decoded = base64_decode($encoded, true);

        if ($decoded === false || $decoded === '') {
            $this->reject('credentials', 'must contain valid base64');
        }

        return $decoded;
    }

    private function readCredentialFile(string $path): string
    {
        if (! is_file($path) || ! is_readable($path)) {
            $this->reject(
                'credentials',
                'must identify a readable JSON file, contain a JSON object, or use a base64: prefix',
            );
        }

        $contents = file_get_contents($path);

        if (! is_string($contents)) {
            $this->reject(
                'credentials',
                'must identify a readable JSON file, contain a JSON object, or use a base64: prefix',
            );
        }

        return $contents;
    }

    private function decodeCredentialJson(string $contents): mixed
    {
        try {
            return json_decode($contents, true, flags: JSON_THROW_ON_ERROR);
        } catch (JsonException $exception) {
            $this->reject('credentials', 'must contain valid JSON', $exception);
        }
    }

    /**
     * @param  array<array-key, mixed>  $credential
     */
    private function assertValidServiceAccountCredential(array $credential): void
    {
        $clientEmail = $credential['client_email'] ?? null;

        if (! is_string($clientEmail) || trim($clientEmail) === '') {
            $this->reject('credentials', 'must contain a valid service-account credential');
        }

        $privateKey = $credential['private_key'] ?? null;

        if (
            ! is_string($privateKey)
            || trim($privateKey) === ''
            || str_contains($privateKey, "\0")
            || str_starts_with(strtolower(ltrim($privateKey)), 'file://')
        ) {
            $this->reject('credentials', 'must contain a valid service-account private key');
        }

        $key = openssl_pkey_get_private($privateKey, '');

        if ($key === false) {
            $this->drainOpenSslErrors();
            $this->reject('credentials', 'must contain a valid service-account private key');
        }

        $details = openssl_pkey_get_details($key);

        if (
            ! is_array($details)
            || ($details['type'] ?? null) !== OPENSSL_KEYTYPE_RSA
            || ! is_int($details['bits'] ?? null)
            || $details['bits'] < self::MINIMUM_RSA_KEY_BITS
        ) {
            $this->reject('credentials', 'must contain a valid service-account private key');
        }
    }

    private function drainOpenSslErrors(): void
    {
        while (openssl_error_string() !== false) {
        }
    }

    private function requiredString(string $key, string $requirement): string
    {
        $value = $this->config[$key] ?? null;

        if (! is_string($value) || trim($value) === '') {
            $this->reject($key, $requirement);
        }

        return $value;
    }

    private function optionalString(string $key): ?string
    {
        $value = $this->config[$key] ?? null;

        if ($value === null || $value === '') {
            return null;
        }

        return $this->requiredString($key, 'must be null or a non-empty string');
    }

    private function boolean(string $key, bool $default): bool
    {
        $value = $this->config[$key] ?? $default;

        if (! is_bool($value)) {
            $this->reject($key, 'must be a boolean');
        }

        return $value;
    }

    private function positiveInteger(string $key, int $default): int
    {
        $value = ConfigValue::parseInt($this->config[$key] ?? $default);

        if ($value === null || $value < 1) {
            $this->reject($key, 'must be a positive integer');
        }

        return $value;
    }

    private function rejectEndpoint(): never
    {
        $this->reject('endpoint', 'must be a hostname with an optional port');
    }

    private function reject(string $setting, string $requirement, ?Throwable $previous = null): never
    {
        throw ConfigurationException::pubSubSetting(
            $this->connectionName,
            $setting,
            $requirement,
            $previous,
        );
    }
}
