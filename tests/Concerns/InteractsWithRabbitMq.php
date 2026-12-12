<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Tests\Concerns;

use Illuminate\Http\Client\ConnectionException;
use Illuminate\Http\Client\PendingRequest;
use Illuminate\Http\Client\RequestException;
use Illuminate\Support\Facades\Http;
use Spoolrail\Spoolrail\SpoolrailManager;
use Throwable;

trait InteractsWithRabbitMq
{
    private string $rabbitMqVhost;

    private PendingRequest $rabbitMqManagement;

    /** @var list<string> */
    private array $rabbitMqUsers = [];

    protected function setUpInteractsWithRabbitMq(): void
    {
        $this->rabbitMqVhost = $this->isolatedVhostName();
        $this->rabbitMqManagement = $this->managementApi();

        $this->createIsolatedVhost();
        $this->pointSpoolrailAtIsolatedVhost();
    }

    protected function tearDownInteractsWithRabbitMq(): void
    {
        $this->disconnectFromRabbitMq();
        $this->deleteRabbitMqUsers();
        $this->deleteIsolatedVhost();
    }

    /**
     * @param  list<string>  $tags
     */
    protected function createRabbitMqUser(string $password, array $tags): string
    {
        $username = 'spoolrail-test-'.bin2hex(random_bytes(6));

        $this->rabbitMqManagement
            ->put('/api/users/'.rawurlencode($username), [
                'password' => $password,
                'tags' => $tags,
            ])
            ->throw();
        $this->rabbitMqUsers[] = $username;
        $this->grantAccessToIsolatedVhost($username);

        return $username;
    }

    protected function defaultToQuorumQueues(): void
    {
        $this->rabbitMqManagement
            ->put("/api/vhosts/$this->rabbitMqVhost", [
                'default_queue_type' => 'quorum',
            ])
            ->throw();
    }

    /**
     * @return array<string, mixed>
     *
     * @throws ConnectionException
     * @throws RequestException
     */
    protected function rabbitMqQueue(string $queue): array
    {
        return $this->rabbitMqManagement
            ->get($this->rabbitMqResourcePath('queues', $queue))
            ->throw()
            ->json();
    }

    protected function rabbitMqQueueExists(string $queue): bool
    {
        return $this->rabbitMqManagement
            ->get($this->rabbitMqResourcePath('queues', $queue))
            ->successful();
    }

    protected function rabbitMqExchangeExists(string $exchange): bool
    {
        return $this->rabbitMqManagement
            ->get($this->rabbitMqResourcePath('exchanges', $exchange))
            ->successful();
    }

    protected function declareRabbitMqQueue(string $queue): void
    {
        $this->rabbitMqManagement
            ->put($this->rabbitMqResourcePath('queues', $queue), [
                'durable' => true,
                'auto_delete' => false,
                'arguments' => (object) [],
            ])
            ->throw();
    }

    protected function deleteRabbitMqQueue(string $queue): void
    {
        $this->rabbitMqManagement
            ->delete($this->rabbitMqResourcePath('queues', $queue))
            ->throw();
    }

    protected function publishRawRabbitMqMessage(string $exchange, string $payload): void
    {
        $this->rabbitMqManagement
            ->post(
                $this->rabbitMqResourcePath('exchanges', $exchange).'/publish',
                [
                    'properties' => (object) [],
                    'routing_key' => '',
                    'payload' => $payload,
                    'payload_encoding' => 'string',
                ],
            )
            ->throw();
    }

    protected function declareRabbitMqExchange(
        string $exchange,
        string $type = 'fanout',
    ): void {
        $this->rabbitMqManagement
            ->put($this->rabbitMqResourcePath('exchanges', $exchange), [
                'type' => $type,
                'durable' => true,
                'auto_delete' => false,
                'internal' => false,
                'arguments' => (object) [],
            ])
            ->throw();
    }

    protected function addRabbitMqConnection(string $name): void
    {
        config()->set(
            "spoolrail.connections.$name",
            config('spoolrail.connections.rabbitmq'),
        );
    }

    /**
     * @return list<array<string, mixed>>
     *
     * @throws ConnectionException
     * @throws RequestException
     */
    protected function drainRabbitMqDeliveries(string $queue, int $count): array
    {
        return $this->rabbitMqManagement
            ->post(
                $this->rabbitMqResourcePath('queues', $queue).'/get',
                [
                    'count' => $count,
                    'ackmode' => 'ack_requeue_false',
                    'encoding' => 'auto',
                ],
            )
            ->throw()
            ->json();
    }

    private function isolatedVhostName(): string
    {
        return 'spoolrail-test-'.bin2hex(random_bytes(6));
    }

    private function managementApi(): PendingRequest
    {
        return Http::baseUrl(
            (string) config('spoolrail.connections.rabbitmq.management.url'),
        )->withBasicAuth(
            (string) config('spoolrail.connections.rabbitmq.management.username'),
            (string) config('spoolrail.connections.rabbitmq.management.password'),
        );
    }

    private function createIsolatedVhost(): void
    {
        $this->rabbitMqManagement
            ->send('PUT', "/api/vhosts/$this->rabbitMqVhost")
            ->throw();

        try {
            $this->grantAccessToIsolatedVhost(
                (string) config('spoolrail.connections.rabbitmq.username'),
            );
        } catch (Throwable $exception) {
            $this->rabbitMqManagement->delete("/api/vhosts/$this->rabbitMqVhost");

            throw $exception;
        }
    }

    private function grantAccessToIsolatedVhost(string $username): void
    {
        $username = rawurlencode($username);

        $this->rabbitMqManagement
            ->put("/api/permissions/$this->rabbitMqVhost/$username", [
                'configure' => '.*',
                'write' => '.*',
                'read' => '.*',
            ])
            ->throw();
    }

    private function pointSpoolrailAtIsolatedVhost(): void
    {
        config()->set('spoolrail.connections.rabbitmq.vhost', $this->rabbitMqVhost);
    }

    private function rabbitMqResourcePath(string $resource, string $name): string
    {
        return '/api/'.$resource.'/'.rawurlencode($this->rabbitMqVhost).'/'.rawurlencode($name);
    }

    private function disconnectFromRabbitMq(): void
    {
        app(SpoolrailManager::class)->forgetConnection('rabbitmq');
    }

    private function deleteRabbitMqUsers(): void
    {
        foreach ($this->rabbitMqUsers as $username) {
            $this->rabbitMqManagement
                ->delete('/api/users/'.rawurlencode($username))
                ->throw();
        }
    }

    private function deleteIsolatedVhost(): void
    {
        $this->rabbitMqManagement
            ->delete("/api/vhosts/$this->rabbitMqVhost")
            ->throw();
    }
}
