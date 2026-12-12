<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\RabbitMq;

use Closure;
use Exception;
use PhpAmqpLib\Connection\AbstractConnection;
use PhpAmqpLib\Connection\AMQPConnectionConfig;
use PhpAmqpLib\Connection\AMQPConnectionFactory;
use Spoolrail\Spoolrail\Exceptions\TopologyException;

class Connector
{
    public function connect(ConnectionConfig $config): AbstractConnection
    {
        return $this->connectWithFailover(
            $config,
            fn (string $host): AbstractConnection => $this->connectToHost($config, $host),
        );
    }

    public function connectConsumer(ConnectionConfig $config): ConsumerConnection
    {
        return $this->connectWithFailover(
            $config,
            fn (string $host): ConsumerConnection => $this->connectConsumerToHost($config, $host),
        );
    }

    /**
     * @internal
     */
    public function ensureVersionIsSupported(AbstractConnection $amqpConnection): void
    {
        $version = $this->serverVersion($amqpConnection);

        if (! is_string($version) || version_compare($version, Version::MINIMUM, '<')) {
            $amqpConnection->close();

            $reportedVersion = is_string($version) ? $version : 'unknown';

            throw TopologyException::unsupportedRabbitMqVersion($reportedVersion, Version::MINIMUM);
        }
    }

    private function serverVersion(AbstractConnection $amqpConnection): ?string
    {
        $versionProperty = $amqpConnection->getServerProperties()['version'] ?? null;

        if (! is_array($versionProperty)) {
            return null;
        }

        $version = $versionProperty[1] ?? null;

        return is_string($version) ? $version : null;
    }

    /**
     * @internal
     */
    public function amqpConfiguration(ConnectionConfig $config, string $host): AMQPConnectionConfig
    {
        $connectionTimeout = (float) $config->connectionTimeout();
        $heartbeat = $config->heartbeat();
        $readWriteTimeout = max(3.0, $connectionTimeout, $heartbeat * 2.0);

        $amqpConfiguration = new AMQPConnectionConfig;
        $amqpConfiguration->setHost($host);
        $amqpConfiguration->setPort($config->port());
        $amqpConfiguration->setUser($config->username());
        $amqpConfiguration->setPassword($config->password());
        $amqpConfiguration->setVhost($config->virtualHost());
        $amqpConfiguration->setConnectionTimeout($connectionTimeout);
        $amqpConfiguration->setHeartbeat($heartbeat);
        $amqpConfiguration->setKeepalive($heartbeat === 0);
        $amqpConfiguration->setConnectionName("spoolrail:$config->connectionName");
        $amqpConfiguration->setReadTimeout($readWriteTimeout);
        $amqpConfiguration->setWriteTimeout($readWriteTimeout);
        $amqpConfiguration->setChannelRPCTimeout($connectionTimeout);

        if ($config->scheme() === 'amqps') {
            $amqpConfiguration->setIsSecure(true);
            $amqpConfiguration->setSslVerify(true);
            $amqpConfiguration->setSslVerifyName(true);
            $amqpConfiguration->setSslCaCert($config->caFile());
        }

        return $amqpConfiguration;
    }

    /**
     * @internal
     *
     * @return resource|null
     */
    public function streamContext(AMQPConnectionConfig $amqpConfiguration)
    {
        $context = $amqpConfiguration->getStreamContext();

        if (! $amqpConfiguration->isSecure()) {
            return $context;
        }

        if ($context === null) {
            $context = stream_context_create();
        }

        $options = array_filter([
            'cafile' => $amqpConfiguration->getSslCaCert(),
            'capath' => $amqpConfiguration->getSslCaPath(),
            'local_cert' => $amqpConfiguration->getSslCert(),
            'local_pk' => $amqpConfiguration->getSslKey(),
            'verify_peer' => $amqpConfiguration->getSslVerify(),
            'verify_peer_name' => $amqpConfiguration->getSslVerifyName(),
            'passphrase' => $amqpConfiguration->getSslPassPhrase(),
            'ciphers' => $amqpConfiguration->getSslCiphers(),
            'security_level' => $amqpConfiguration->getSslSecurityLevel(),
            'crypto_method' => $amqpConfiguration->getSslCryptoMethod(),
        ], static fn (mixed $value): bool => $value !== null);

        foreach ($options as $option => $value) {
            stream_context_set_option($context, 'ssl', $option, $value);
        }

        return $context;
    }

    /**
     * @template TConnection of AbstractConnection
     *
     * @param  Closure(string): TConnection  $connectToHost
     * @return TConnection
     */
    private function connectWithFailover(ConnectionConfig $config, Closure $connectToHost): AbstractConnection
    {
        $hosts = $config->hosts();
        $lastHost = array_pop($hosts);

        foreach ($hosts as $host) {
            try {
                return $connectToHost($host);
            } catch (Exception) {
                // Try the next configured host while establishing the connection.
            }
        }

        return $connectToHost($lastHost);
    }

    private function connectToHost(ConnectionConfig $config, string $host): AbstractConnection
    {
        $amqpConnection = AMQPConnectionFactory::create($this->amqpConfiguration($config, $host));

        $this->ensureVersionIsSupported($amqpConnection);

        return $amqpConnection;
    }

    private function connectConsumerToHost(ConnectionConfig $config, string $host): ConsumerConnection
    {
        $amqpConfiguration = $this->amqpConfiguration($config, $host);
        $amqpConnection = new ConsumerConnection(
            $amqpConfiguration->getHost(),
            $amqpConfiguration->getPort(),
            $amqpConfiguration->getUser(),
            $amqpConfiguration->getPassword(),
            $amqpConfiguration->getVhost(),
            $amqpConfiguration->isInsist(),
            $amqpConfiguration->getLoginMethod(),
            null,
            $amqpConfiguration->getLocale(),
            $amqpConfiguration->getConnectionTimeout(),
            min($amqpConfiguration->getReadTimeout(), $amqpConfiguration->getWriteTimeout()),
            $this->streamContext($amqpConfiguration),
            $amqpConfiguration->isKeepalive(),
            $amqpConfiguration->getHeartbeat(),
            $amqpConfiguration->getChannelRPCTimeout(),
            null,
            $amqpConfiguration,
        );

        $this->ensureVersionIsSupported($amqpConnection);

        return $amqpConnection;
    }
}
