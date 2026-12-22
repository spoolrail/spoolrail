<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\RabbitMq;

use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Support\ConfigValue;

readonly class ConnectionConfig
{
    private const array FORBIDDEN_MANAGEMENT_URL_PARTS = [
        'user' => true,
        'pass' => true,
        'query' => true,
        'fragment' => true,
    ];

    /**
     * @param  array<array-key, mixed>  $config
     */
    public function __construct(
        public string $connectionName,
        private array $config,
    ) {
        $this->scheme();
        $this->hosts();
        $this->port();
        $this->username();
        $this->password();
        $this->virtualHost();
        $this->caFile();
        $this->connectionTimeout();
        $this->heartbeat();
        $this->publisherConfirmTimeout();
        $this->prefetch();
        $this->singleActiveConsumer();
    }

    public function scheme(): string
    {
        $scheme = $this->string($this->config, 'scheme', 'amqp', 'scheme');

        if (! in_array($scheme, ['amqp', 'amqps'], true)) {
            $this->reject('scheme', 'must be [amqp] or [amqps]');
        }

        return $scheme;
    }

    /**
     * @return non-empty-list<string>
     */
    public function hosts(): array
    {
        $hasHost = array_key_exists('host', $this->config) && $this->config['host'] !== null;
        $hasHosts = array_key_exists('hosts', $this->config) && $this->config['hosts'] !== null;

        if ($hasHost && $hasHosts) {
            $this->reject('hosts', 'cannot be configured together with [host]');
        }

        if ($hasHosts) {
            return $this->hostList($this->config['hosts']);
        }

        if ($hasHost) {
            $host = $this->config['host'];

            if (! is_string($host) || trim($host) === '') {
                $this->reject('host', 'must be a non-empty string');
            }

            return [$host];
        }

        return ['127.0.0.1'];
    }

    public function port(): int
    {
        return $this->integerInRange('port', 5_672, 1, 65_535);
    }

    public function username(): string
    {
        return $this->string($this->config, 'username', 'guest', 'username');
    }

    public function password(): string
    {
        return $this->string($this->config, 'password', 'guest', 'password');
    }

    public function virtualHost(): string
    {
        return $this->string($this->config, 'vhost', '/', 'vhost');
    }

    public function caFile(): ?string
    {
        return $this->optionalString($this->config, 'ca_file', 'ca_file');
    }

    public function connectionTimeout(): int
    {
        return $this->positiveInteger('connection_timeout', 3);
    }

    public function heartbeat(): int
    {
        return $this->integerInRange('heartbeat', 60, 0, 65_535);
    }

    public function publisherConfirmTimeout(): int
    {
        return $this->positiveInteger('publisher_confirm_timeout', 60);
    }

    public function prefetch(): int
    {
        return $this->integerInRange('prefetch', 10, 1, 65_535);
    }

    public function singleActiveConsumer(): bool
    {
        $singleActiveConsumer = $this->config['single_active_consumer'] ?? true;

        if (! is_bool($singleActiveConsumer)) {
            $this->reject('single_active_consumer', 'must be a boolean');
        }

        return $singleActiveConsumer;
    }

    public function management(): ManagementConfig
    {
        $config = $this->config['management'] ?? [];

        if (! is_array($config)) {
            $this->reject('management', 'must be an array');
        }

        return new ManagementConfig(
            $this->managementUrl($config),
            $this->string($config, 'username', $this->username(), 'management.username'),
            $this->string($config, 'password', $this->password(), 'management.password'),
            $this->optionalString($config, 'ca_file', 'management.ca_file'),
        );
    }

    /**
     * @return non-empty-list<string>
     */
    private function hostList(mixed $hosts): array
    {
        if (! is_array($hosts) || $hosts === [] || ! array_is_list($hosts)) {
            $this->reject('hosts', 'must be a non-empty list of hostnames');
        }

        $validated = [];

        foreach ($hosts as $host) {
            if (! is_string($host) || trim($host) === '') {
                $this->reject('hosts', 'must be a non-empty list of hostnames');
            }

            $validated[] = $host;
        }

        return $validated;
    }

    /**
     * @param  array<array-key, mixed>  $config
     */
    private function managementUrl(array $config): string
    {
        $url = $this->string($config, 'url', 'http://127.0.0.1:15672', 'management.url');
        $parts = parse_url($url);

        if (! is_array($parts)) {
            $this->rejectManagementUrl();
        }

        if (! in_array($parts['scheme'] ?? null, ['http', 'https'], true)) {
            $this->rejectManagementUrl();
        }

        if (! isset($parts['host'])) {
            $this->rejectManagementUrl();
        }

        if (array_intersect_key($parts, self::FORBIDDEN_MANAGEMENT_URL_PARTS) !== []) {
            $this->rejectManagementUrl();
        }

        return rtrim($url, '/');
    }

    private function rejectManagementUrl(): never
    {
        $this->reject(
            'management.url',
            'must be an HTTP or HTTPS endpoint without embedded credentials, query, or fragment',
        );
    }

    /**
     * @param  array<array-key, mixed>  $source
     */
    private function string(array $source, string $key, string $default, string $setting): string
    {
        $value = $source[$key] ?? $default;

        if (! is_string($value)) {
            $this->reject($setting, 'must be a string');
        }

        return $value;
    }

    /**
     * @param  array<array-key, mixed>  $source
     */
    private function optionalString(array $source, string $key, string $setting): ?string
    {
        $value = $source[$key] ?? null;

        if ($value === null || $value === '') {
            return null;
        }

        if (! is_string($value) || trim($value) === '') {
            $this->reject($setting, 'must be null or a non-empty string');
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

    private function integerInRange(string $key, int $default, int $min, int $max): int
    {
        $value = ConfigValue::parseInt($this->config[$key] ?? $default);

        if ($value === null || $value < $min || $value > $max) {
            $this->reject($key, "must be an integer from $min through $max");
        }

        return $value;
    }

    private function reject(string $setting, string $requirement): never
    {
        throw ConfigurationException::rabbitMqSetting(
            $this->connectionName,
            $setting,
            $requirement,
        );
    }
}
