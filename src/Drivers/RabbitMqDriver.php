<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Drivers;

use Carbon\CarbonImmutable;
use Closure;
use LogicException;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Connection\AbstractConnection;
use PhpAmqpLib\Exception\AMQPBasicCancelException;
use PhpAmqpLib\Exception\AMQPChannelClosedException;
use PhpAmqpLib\Exception\AMQPProtocolChannelException;
use PhpAmqpLib\Message\AMQPMessage;
use PhpAmqpLib\Wire\AMQPTable;
use Spoolrail\Spoolrail\Contracts\CanClose;
use Spoolrail\Spoolrail\Contracts\CanManageTopology;
use Spoolrail\Spoolrail\Contracts\CanWaitForConsumerIo;
use Spoolrail\Spoolrail\Contracts\Driver;
use Spoolrail\Spoolrail\Contracts\TopologyPlan;
use Spoolrail\Spoolrail\Delivery;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Spoolrail\Spoolrail\Exceptions\InvalidMessageException;
use Spoolrail\Spoolrail\Exceptions\PublicationException;
use Spoolrail\Spoolrail\Exceptions\SpoolrailException;
use Spoolrail\Spoolrail\Exceptions\TopologyException;
use Spoolrail\Spoolrail\RabbitMq\ConnectionConfig;
use Spoolrail\Spoolrail\RabbitMq\Connector;
use Spoolrail\Spoolrail\RabbitMq\ConsumerConnection;
use Spoolrail\Spoolrail\RabbitMq\ResourceName;
use Spoolrail\Spoolrail\Subscriptions\Subscription;
use Spoolrail\Spoolrail\Topology\OwnershipPrefix;
use Throwable;

/**
 * @implements Driver<AMQPMessage>
 */
class RabbitMqDriver implements CanClose, CanManageTopology, CanWaitForConsumerIo, Driver
{
    private ?AbstractConnection $publisherConnection = null;

    private ?AMQPChannel $publisherChannel = null;

    private ?ConsumerConnection $consumerConnection = null;

    /**
     * @var array<string, AMQPChannel>
     */
    private array $consumerChannels = [];

    /**
     * @var array<int, string>
     */
    private array $channelSubscriptions = [];

    /**
     * @var array<string, array{received: Closure, fail: Closure}>
     */
    private array $pendingReceives = [];

    /**
     * @var array<string, list<AMQPMessage>>
     */
    private array $bufferedMessages = [];

    /**
     * @var array<string, Throwable>
     */
    private array $pendingFailures = [];

    public function __construct(
        private ConnectionConfig $config,
        private Connector $connector,
        private CanManageTopology $topology,
        private OwnershipPrefix $ownershipPrefix,
        private int $idleWaitMilliseconds = 100,
    ) {}

    public function __destruct()
    {
        $this->close();
    }

    /**
     * @param  array<string, string>  $headers
     */
    public function publish(
        string $topic,
        string $body,
        array $headers,
        ?string $orderingKey = null,
    ): void {
        ResourceName::topic($topic);

        try {
            $this->discardIdlePublisherConnection();
            $channel = $this->publisherChannel();
            $message = new AMQPMessage(
                $body,
                $this->messageProperties($body, $headers),
            );
        } catch (ConfigurationException|InvalidMessageException|PublicationException $exception) {
            $this->discardPublisherConnection();

            throw $exception;
        } catch (TopologyException $exception) {
            $this->discardPublisherConnection();

            throw PublicationException::rejected($exception);
        } catch (Throwable $exception) {
            $this->discardPublisherConnection();

            throw PublicationException::notSent($exception);
        }

        $this->publishAndAwaitConfirmation($channel, $message, $topic);
    }

    private function publishAndAwaitConfirmation(
        AMQPChannel $channel,
        AMQPMessage $message,
        string $topic,
    ): void {
        try {
            $channel->basic_publish($message, $topic);
            $channel->wait_for_pending_acks($this->config->publisherConfirmTimeout());
        } catch (PublicationException $exception) {
            $this->discardPublisherConnection();

            throw $exception;
        } catch (AMQPProtocolChannelException $exception) {
            $this->discardPublisherConnection();

            if (in_array($exception->getCode(), [403, 404, 406], true)) {
                throw PublicationException::rejected($exception);
            }

            throw PublicationException::outcomeUnknown($exception);
        } catch (Throwable $exception) {
            $this->discardPublisherConnection();

            throw PublicationException::outcomeUnknown($exception);
        }
    }

    public function receive(
        string $subscription,
        Closure $received,
        Closure $fail,
    ): void {
        if (isset($this->pendingFailures[$subscription])) {
            $failure = $this->pendingFailures[$subscription];
            $this->closeOpenChannel($this->detachSubscription($subscription));
            $fail($failure);

            return;
        }

        if (($message = $this->shiftBufferedMessage($subscription)) instanceof AMQPMessage) {
            $received([$this->delivery($message)]);

            return;
        }

        if (isset($this->consumerChannels[$subscription])) {
            $this->pendingReceives[$subscription] = ['received' => $received, 'fail' => $fail];

            return;
        }

        $channelFailure = $this->registerConsumer($subscription);

        if ($channelFailure instanceof Throwable) {
            $fail($channelFailure);

            return;
        }

        $this->pendingReceives[$subscription] = ['received' => $received, 'fail' => $fail];
        $this->dispatchPendingReceive($subscription);
    }

    /**
     * @param  Delivery<AMQPMessage>  $delivery
     */
    public function acknowledge(
        Delivery $delivery,
        Closure $acknowledged,
        Closure $fail,
    ): void {
        $channelFailure = null;

        try {
            $delivery->receipt->ack();
        } catch (Throwable $exception) {
            if (! $this->isChannelScopedFailure($exception)) {
                $this->discardConsumerConnection();

                throw ConsumerException::settlementFailed($exception);
            }

            $this->detachChannel($delivery->receipt->getChannel());
            $channelFailure = $exception;
        }

        if ($channelFailure instanceof Throwable) {
            $fail($channelFailure);

            return;
        }

        $acknowledged();
    }

    /**
     * @param  Delivery<AMQPMessage>  $delivery
     */
    public function release(
        Delivery $delivery,
        Closure $released,
        Closure $fail,
    ): void {
        $channel = $delivery->receipt->getChannel();

        if (! $channel instanceof AMQPChannel) {
            $this->discardConsumerConnection();

            throw ConsumerException::settlementFailed(
                new LogicException('RabbitMQ delivery receipt has no channel.'),
            );
        }

        $this->detachChannel($channel);
        $channelFailure = null;

        try {
            $channel->close();
        } catch (Throwable $exception) {
            if (! $this->isChannelScopedFailure($exception)) {
                $this->discardConsumerConnection();

                throw ConsumerException::settlementFailed($exception);
            }

            $channelFailure = $exception;
        }

        if ($channelFailure instanceof Throwable) {
            $fail($channelFailure);

            return;
        }

        $released();
    }

    public function waitForConsumerIo(): void
    {
        $connection = $this->consumerConnection;

        if (! $connection instanceof ConsumerConnection) {
            usleep($this->idleWaitMilliseconds * 1_000);

            return;
        }

        try {
            $channel = $connection->waitForAnyChannel($this->idleWaitMilliseconds / 1_000);
        } catch (Throwable $exception) {
            $this->discardConsumerConnection();

            throw ConsumerException::consumerStopped($exception);
        }

        if (! $channel instanceof AMQPChannel) {
            $this->completeIdleReceives();

            return;
        }

        $subscription = $this->channelSubscriptions[spl_object_id($channel)] ?? null;
        $channelFailure = $this->waitChannel($channel, $connection->getReadTimeout());

        if ($channelFailure instanceof Throwable) {
            $this->handleChannelFailure($subscription, $channel, $channelFailure);

            return;
        }

        if ($subscription !== null) {
            $this->dispatchPendingReceive($subscription);
        }
    }

    public function close(): void
    {
        $this->discardPublisherConnection();
        $this->discardConsumerConnection();
    }

    /**
     * @param  list<Subscription>  $subscriptions
     */
    public function planSync(array $subscriptions, string $ownershipPrefix): TopologyPlan
    {
        return $this->topology->planSync($subscriptions, $ownershipPrefix);
    }

    /**
     * @param  list<Subscription>  $subscriptions
     * @return list<string> Physical subscription resource names not represented by the declarations
     */
    public function undeclaredSubscriptionResourceNames(
        array $subscriptions,
        string $ownershipPrefix,
    ): array {
        return $this->topology->undeclaredSubscriptionResourceNames(
            $subscriptions,
            $ownershipPrefix,
        );
    }

    public function deleteSubscription(string $physicalName): void
    {
        $this->topology->deleteSubscription($physicalName);
    }

    public function deleteTopic(string $topic): void
    {
        $this->topology->deleteTopic($topic);
    }

    private function publisherChannel(): AMQPChannel
    {
        if ($this->publisherChannel instanceof AMQPChannel) {
            return $this->publisherChannel;
        }

        $channel = $this->publisherConnection()->channel();
        $channel->confirm_select();
        $channel->set_nack_handler(static function (): never {
            throw PublicationException::rejected();
        });

        return $this->publisherChannel = $channel;
    }

    private function publisherConnection(): AbstractConnection
    {
        return $this->publisherConnection ??= $this->connector->connect($this->config);
    }

    private function registerConsumer(string $subscription): ?Throwable
    {
        $queue = ResourceName::queue($this->ownershipPrefix->current(), $subscription);
        $channel = null;

        try {
            $channel = $this->consumerConnection()->channel();
            $channel->basic_qos(0, $this->config->prefetch(), false);
            $channel->basic_consume(
                $queue,
                '',
                false,
                false,
                false,
                false,
                function (AMQPMessage $message) use ($subscription): void {
                    $this->bufferedMessages[$subscription][] = $message;
                },
            );
        } catch (Throwable $exception) {
            if ($this->isChannelScopedFailure($exception)) {
                $this->closeOpenChannel($channel);
                unset($this->bufferedMessages[$subscription]);

                return $exception;
            }

            $this->discardConsumerConnection();

            if ($exception instanceof SpoolrailException) {
                throw $exception;
            }

            throw ConsumerException::consumerStopped($exception);
        }

        $this->consumerChannels[$subscription] = $channel;
        $this->channelSubscriptions[spl_object_id($channel)] = $subscription;

        return null;
    }

    private function consumerConnection(): ConsumerConnection
    {
        return $this->consumerConnection ??= $this->connector->connectConsumer($this->config);
    }

    private function isChannelScopedFailure(Throwable $exception): bool
    {
        return ($exception instanceof AMQPProtocolChannelException || $exception instanceof AMQPChannelClosedException)
            && $this->isConsumerConnectionConnected();
    }

    private function isConsumerConnectionConnected(): bool
    {
        return $this->consumerConnection instanceof ConsumerConnection
            && $this->consumerConnection->isConnected();
    }

    private function waitChannel(AMQPChannel $channel, float $timeout): ?Throwable
    {
        try {
            $channel->wait(non_blocking: false, timeout: $timeout);
        } catch (Throwable $exception) {
            if ($exception instanceof AMQPBasicCancelException || $this->isChannelScopedFailure($exception)) {
                return $exception;
            }

            $this->discardConsumerConnection();

            throw ConsumerException::consumerStopped($exception);
        }

        return null;
    }

    private function handleChannelFailure(?string $subscription, AMQPChannel $channel, Throwable $failure): void
    {
        if ($subscription === null) {
            if ($failure instanceof AMQPBasicCancelException) {
                $this->closeOpenChannel($channel);
            }

            return;
        }

        $operation = $this->pendingReceives[$subscription] ?? null;

        if ($operation === null) {
            unset($this->bufferedMessages[$subscription]);
            $this->pendingFailures[$subscription] ??= $failure;

            return;
        }

        $this->detachSubscription($subscription);

        if ($failure instanceof AMQPBasicCancelException) {
            $this->closeOpenChannel($channel);
        }

        ($operation['fail'])($failure);
    }

    private function closeOpenChannel(?AMQPChannel $channel): void
    {
        if (! $channel instanceof AMQPChannel || ! $channel->is_open()) {
            return;
        }

        try {
            $channel->close();
        } catch (Throwable $exception) {
            if ($this->isChannelScopedFailure($exception)) {
                return;
            }

            $this->discardConsumerConnection();

            throw ConsumerException::consumerStopped($exception);
        }
    }

    private function dispatchPendingReceive(string $subscription): void
    {
        if (! isset($this->pendingReceives[$subscription])) {
            return;
        }

        $message = $this->shiftBufferedMessage($subscription);

        if (! $message instanceof AMQPMessage) {
            return;
        }

        $operation = $this->pendingReceives[$subscription];
        unset($this->pendingReceives[$subscription]);

        ($operation['received'])([$this->delivery($message)]);
    }

    private function completeIdleReceives(): void
    {
        $pending = $this->pendingReceives;
        $this->pendingReceives = [];

        foreach ($pending as $operation) {
            ($operation['received'])([]);
        }
    }

    private function shiftBufferedMessage(string $subscription): ?AMQPMessage
    {
        $buffered = $this->bufferedMessages[$subscription] ?? [];
        $message = array_shift($buffered);

        if (! $message instanceof AMQPMessage) {
            return null;
        }

        if ($buffered === []) {
            unset($this->bufferedMessages[$subscription]);
        } else {
            $this->bufferedMessages[$subscription] = $buffered;
        }

        return $message;
    }

    private function detachSubscription(string $subscription): ?AMQPChannel
    {
        $channel = $this->consumerChannels[$subscription] ?? null;
        unset(
            $this->consumerChannels[$subscription],
            $this->pendingReceives[$subscription],
            $this->bufferedMessages[$subscription],
            $this->pendingFailures[$subscription],
        );

        if ($channel instanceof AMQPChannel) {
            unset($this->channelSubscriptions[spl_object_id($channel)]);
        }

        return $channel;
    }

    private function detachChannel(?AMQPChannel $channel): void
    {
        if (! $channel instanceof AMQPChannel) {
            return;
        }

        $channelId = spl_object_id($channel);
        $subscription = $this->channelSubscriptions[$channelId] ?? null;
        unset($this->channelSubscriptions[$channelId]);

        if ($subscription !== null && ($this->consumerChannels[$subscription] ?? null) === $channel) {
            $this->detachSubscription($subscription);
        }
    }

    /**
     * @return Delivery<AMQPMessage>
     */
    private function delivery(AMQPMessage $message): Delivery
    {
        $messageId = $this->property($message, 'message_id');
        $timestamp = $this->property($message, 'timestamp');

        return new Delivery(
            body: $message->getBody(),
            receipt: $message,
            headers: $this->headers($message),
            transportMessageId: is_string($messageId) ? $messageId : null,
            transportPublishedAt: is_int($timestamp)
                ? CarbonImmutable::createFromTimestampUTC($timestamp)
                : null,
            redelivered: $message->isRedelivered(),
        );
    }

    private function property(AMQPMessage $message, string $name): mixed
    {
        return $message->has($name) ? $message->get($name) : null;
    }

    /**
     * @param  array<string, string>  $headers
     * @return array<string, mixed>
     */
    private function messageProperties(string $body, array $headers): array
    {
        /** @var array{id: string, type: string, published_at: string} $envelope */
        $envelope = json_decode($body, true, flags: JSON_THROW_ON_ERROR);

        $properties = [
            'content_type' => 'application/json',
            'delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT,
            'message_id' => $envelope['id'],
            'type' => $envelope['type'],
            'timestamp' => CarbonImmutable::parse($envelope['published_at'])->getTimestamp(),
        ];

        if ($headers !== []) {
            $properties['application_headers'] = new AMQPTable($headers);
        }

        return $properties;
    }

    /**
     * @return array<string, mixed>
     */
    private function headers(AMQPMessage $message): array
    {
        if (! $message->has('application_headers')) {
            return [];
        }

        $headers = $message->get('application_headers');

        if (! $headers instanceof AMQPTable) {
            return [];
        }

        $nativeHeaders = [];

        foreach ($headers->getNativeData() as $key => $value) {
            if (is_string($key)) {
                $nativeHeaders[$key] = $value;
            }
        }

        return $nativeHeaders;
    }

    private function discardIdlePublisherConnection(): void
    {
        $connection = $this->publisherConnection;

        if (! $this->publisherChannel instanceof AMQPChannel || ! $connection instanceof AbstractConnection) {
            return;
        }

        if ($this->isPublisherConnectionIdle($connection)) {
            $this->discardPublisherConnection();
        }
    }

    private function isPublisherConnectionIdle(AbstractConnection $connection): bool
    {
        $heartbeat = $connection->getHeartbeat();
        $lastActivity = $connection->getLastActivity();

        return $heartbeat > 0
            && $lastActivity > 0
            && microtime(true) - $lastActivity >= $heartbeat * 2;
    }

    private function discardPublisherConnection(): void
    {
        $connection = $this->publisherConnection;
        $this->publisherConnection = null;
        $this->publisherChannel = null;

        $this->closeConnection($connection);
    }

    private function discardConsumerConnection(): void
    {
        $connection = $this->consumerConnection;
        $this->consumerConnection = null;
        $this->consumerChannels = [];
        $this->channelSubscriptions = [];
        $this->pendingReceives = [];
        $this->bufferedMessages = [];
        $this->pendingFailures = [];

        $this->closeConnection($connection);
    }

    private function closeConnection(?AbstractConnection $connection): void
    {
        if (! $connection instanceof AbstractConnection) {
            return;
        }

        try {
            $connection->close();
        } catch (Throwable) {
            // Preserve the operation failure that made this connection unusable.
        }
    }
}
