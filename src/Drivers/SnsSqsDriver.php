<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Drivers;

use Aws\Exception\AwsException;
use Aws\Exception\CredentialsException;
use Aws\ResultInterface;
use Aws\Sns\SnsClient;
use Aws\Sqs\SqsClient;
use Carbon\CarbonImmutable;
use Closure;
use GuzzleHttp\Handler\CurlMultiHandler;
use GuzzleHttp\Promise\PromiseInterface;
use InvalidArgumentException;
use Ramsey\Uuid\Uuid;
use Spoolrail\Spoolrail\Contracts\CanBatchSettlement;
use Spoolrail\Spoolrail\Contracts\CanClose;
use Spoolrail\Spoolrail\Contracts\CanManageTopology;
use Spoolrail\Spoolrail\Contracts\CanWaitForConsumerIo;
use Spoolrail\Spoolrail\Contracts\Driver;
use Spoolrail\Spoolrail\Contracts\TopologyPlan;
use Spoolrail\Spoolrail\Delivery;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\InvalidMessageException;
use Spoolrail\Spoolrail\Exceptions\PublicationException;
use Spoolrail\Spoolrail\SnsSqs\ConnectionConfig;
use Spoolrail\Spoolrail\SnsSqs\PendingBatchSettlement;
use Spoolrail\Spoolrail\SnsSqs\Receipt;
use Spoolrail\Spoolrail\SnsSqs\ResourceName;
use Spoolrail\Spoolrail\Subscriptions\GuzzleConsumerReactor;
use Spoolrail\Spoolrail\Subscriptions\Subscription;
use Spoolrail\Spoolrail\Topology\OwnershipPrefix;
use Throwable;
use UnexpectedValueException;

/**
 * @implements CanBatchSettlement<Receipt>
 * @implements Driver<Receipt>
 */
class SnsSqsDriver implements CanBatchSettlement, CanClose, CanManageTopology, CanWaitForConsumerIo, Driver
{
    private const string DEFAULT_MESSAGE_GROUP = 'spoolrail';

    private const int MAX_SETTLEMENT_BATCH_SIZE = 10;

    private const int MAX_PARTIAL_FAILURE_RETRIES = 2;

    private const float PARTIAL_FAILURE_BASE_DELAY_SECONDS = 0.05;

    /** @var array<string, string> */
    private array $queueUrls = [];

    /**
     * @var list<array{
     *     due_at: float,
     *     queue_url: string,
     *     deliveries: non-empty-list<Delivery<Receipt>>,
     *     operation: string,
     *     send: Closure(string, non-empty-list<Delivery<Receipt>>): PromiseInterface,
     *     settlement: PendingBatchSettlement,
     *     attempt: int,
     * }>
     */
    private array $settlementRetries = [];

    private GuzzleConsumerReactor $consumerReactor;

    public function __construct(
        private ConnectionConfig $config,
        private SnsClient $sns,
        private SqsClient $sqs,
        private CanManageTopology $topology,
        private OwnershipPrefix $ownershipPrefix,
        CurlMultiHandler $httpHandler,
        int $idleWaitMilliseconds = 100,
    ) {
        $this->consumerReactor = new GuzzleConsumerReactor(
            $httpHandler,
            $idleWaitMilliseconds,
        );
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
        try {
            $request = $this->publicationRequest($topic, $body, $headers, $orderingKey);
        } catch (ConfigurationException|InvalidMessageException $exception) {
            throw $exception;
        } catch (Throwable $exception) {
            throw PublicationException::notSent($exception);
        }

        try {
            $this->sns->publish($request);
        } catch (ConfigurationException|InvalidMessageException $exception) {
            throw $exception;
        } catch (CredentialsException|InvalidArgumentException $exception) {
            throw PublicationException::notSent($exception);
        } catch (AwsException $exception) {
            throw $this->publicationFailure($exception);
        } catch (Throwable $exception) {
            throw PublicationException::outcomeUnknown($exception);
        }
    }

    public function receive(
        string $subscription,
        Closure $received,
        Closure $fail,
    ): void {
        if (isset($this->queueUrls[$subscription])) {
            $this->receiveFromQueue($this->queueUrls[$subscription], $received, $fail);

            return;
        }

        $this->resolveQueueUrl(
            $subscription,
            function (string $queueUrl) use ($received, $fail): void {
                $this->receiveFromQueue($queueUrl, $received, $fail);
            },
            $fail,
        );
    }

    /**
     * @param  Closure(list<Delivery<Receipt>>): void  $received
     * @param  Closure(Throwable): void  $fail
     */
    private function receiveFromQueue(
        string $queueUrl,
        Closure $received,
        Closure $fail,
    ): void {
        try {
            $promise = $this->sqs->receiveMessageAsync($this->receiveRequest($queueUrl));
        } catch (Throwable $exception) {
            $fail($exception);

            return;
        }

        $this->consumerReactor->track(
            $promise,
            function (ResultInterface $result) use ($queueUrl, $received, $fail): void {
                try {
                    $deliveries = $this->deliveries($queueUrl, $result->get('Messages'));
                } catch (Throwable $exception) {
                    $fail($exception);

                    return;
                }

                $received($deliveries);
            },
            $fail,
        );
    }

    /**
     * @return array{
     *     QueueUrl: string,
     *     MaxNumberOfMessages: int,
     *     WaitTimeSeconds: int,
     *     MessageSystemAttributeNames: list<'All'>,
     *     MessageAttributeNames: list<string>,
     *     ReceiveRequestAttemptId?: string,
     * }
     */
    private function receiveRequest(string $queueUrl): array
    {
        $request = [
            'QueueUrl' => $queueUrl,
            'MaxNumberOfMessages' => $this->config->receiveBatchSize(),
            'WaitTimeSeconds' => 20,
            'MessageSystemAttributeNames' => ['All'],
            'MessageAttributeNames' => ['All'],
        ];

        if ($this->config->fifo()) {
            $request['ReceiveRequestAttemptId'] = Uuid::uuid4()->toString();
        }

        return $request;
    }

    /**
     * @param  Delivery<Receipt>  $delivery
     */
    public function acknowledge(
        Delivery $delivery,
        Closure $acknowledged,
        Closure $fail,
    ): void {
        try {
            $promise = $this->sqs->deleteMessageAsync([
                'QueueUrl' => $delivery->receipt->queueUrl,
                'ReceiptHandle' => $delivery->receipt->handle,
            ]);
        } catch (Throwable $exception) {
            $fail($exception);

            return;
        }

        $this->consumerReactor->track(
            $promise,
            function () use ($acknowledged): void {
                $acknowledged();
            },
            $fail,
        );
    }

    /**
     * @param  Delivery<Receipt>  $delivery
     */
    public function release(
        Delivery $delivery,
        Closure $released,
        Closure $fail,
    ): void {
        try {
            $promise = $this->sqs->changeMessageVisibilityAsync([
                'QueueUrl' => $delivery->receipt->queueUrl,
                'ReceiptHandle' => $delivery->receipt->handle,
                'VisibilityTimeout' => 0,
            ]);
        } catch (Throwable $exception) {
            $fail($exception);

            return;
        }

        $this->consumerReactor->track(
            $promise,
            function () use ($released): void {
                $released();
            },
            $fail,
        );
    }

    /** @return positive-int */
    public function settlementBatchSize(): int
    {
        return self::MAX_SETTLEMENT_BATCH_SIZE;
    }

    /**
     * @param  non-empty-list<Delivery<Receipt>>  $deliveries
     * @param  Closure(list<Delivery<Receipt>>, ?Throwable): void  $settled
     */
    public function acknowledgeBatch(
        array $deliveries,
        Closure $settled,
    ): void {
        $this->settleBatch(
            $deliveries,
            'DeleteMessageBatch',
            $this->deleteBatchChunk(...),
            $settled,
        );
    }

    /**
     * @param  non-empty-list<Delivery<Receipt>>  $deliveries
     * @param  Closure(): void  $released
     * @param  Closure(Throwable): void  $fail
     */
    public function releaseBatch(
        array $deliveries,
        Closure $released,
        Closure $fail,
    ): void {
        $this->settleBatch(
            $deliveries,
            'ChangeMessageVisibilityBatch',
            $this->releaseBatchChunk(...),
            static function (array $settled, ?Throwable $failure) use ($released, $fail): void {
                if ($failure instanceof Throwable) {
                    $fail($failure);

                    return;
                }

                $released();
            },
        );
    }

    public function waitForConsumerIo(): void
    {
        $this->startDueSettlementRetries();
        $this->consumerReactor->wait($this->nextSettlementRetryDelayMicroseconds());
        $this->startDueSettlementRetries();
    }

    public function close(): void
    {
        $this->consumerReactor->cancelPending();
        $this->settlementRetries = [];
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
     * @return list<string>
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

    /**
     * @param  array<string, string>  $headers
     * @return array{
     *     TopicArn: string,
     *     Message: string,
     *     MessageAttributes?: array<string, array{DataType: string, StringValue: string}>,
     *     MessageGroupId?: string,
     *     MessageDeduplicationId?: string,
     * }
     */
    private function publicationRequest(
        string $topic,
        string $body,
        array $headers,
        ?string $orderingKey,
    ): array {
        $request = [
            'TopicArn' => ResourceName::topicArn($this->config, $topic),
            'Message' => $body,
        ];

        if ($headers !== []) {
            $request['MessageAttributes'] = array_map(
                static fn (string $value): array => [
                    'DataType' => 'String',
                    'StringValue' => $value,
                ],
                $headers,
            );
        }

        if ($this->config->fifo()) {
            /** @var array{id: string} $envelope */
            $envelope = json_decode($body, true, flags: JSON_THROW_ON_ERROR);

            $request['MessageGroupId'] = $orderingKey ?? self::DEFAULT_MESSAGE_GROUP;
            $request['MessageDeduplicationId'] = $envelope['id'];
        } elseif ($orderingKey !== null) {
            $request['MessageGroupId'] = $orderingKey;
        }

        return $request;
    }

    private function publicationFailure(AwsException $exception): PublicationException
    {
        if ($this->publicationWasThrottled($exception)) {
            return PublicationException::notSent($exception);
        }

        if ($this->publicationWasRejected($exception)) {
            return PublicationException::rejected($exception);
        }

        return PublicationException::outcomeUnknown($exception);
    }

    private function publicationWasThrottled(AwsException $exception): bool
    {
        $errorCode = (string) $exception->getAwsErrorCode();
        if ($exception->getStatusCode() === 429) {
            return true;
        }
        if (stripos($errorCode, 'throttl') !== false) {
            return true;
        }

        return in_array($errorCode, ['RequestLimitExceeded', 'TooManyRequestsException'], true);
    }

    private function publicationWasRejected(AwsException $exception): bool
    {
        $status = $exception->getStatusCode();

        return $status !== null && $status >= 400 && $status < 500 && $status !== 408;
    }

    /**
     * @param  Closure(string): void  $resolved
     * @param  Closure(Throwable): void  $fail
     */
    private function resolveQueueUrl(
        string $subscription,
        Closure $resolved,
        Closure $fail,
    ): void {
        $queueName = ResourceName::queue(
            $this->ownershipPrefix->current(),
            $subscription,
            $this->config->fifo(),
        );

        try {
            $promise = $this->sqs->getQueueUrlAsync([
                'QueueName' => $queueName,
                'QueueOwnerAWSAccountId' => $this->config->accountId(),
            ]);
        } catch (Throwable $exception) {
            $fail($exception);

            return;
        }

        $this->consumerReactor->track(
            $promise,
            function (ResultInterface $result) use ($subscription, $resolved, $fail): void {
                $queueUrl = $result->get('QueueUrl');

                if (! is_string($queueUrl) || $queueUrl === '') {
                    $fail(new UnexpectedValueException('SQS GetQueueUrl returned no queue URL.'));

                    return;
                }

                $this->queueUrls[$subscription] = $queueUrl;
                $resolved($queueUrl);
            },
            $fail,
        );
    }

    /**
     * @return list<Delivery<Receipt>>
     */
    private function deliveries(string $queueUrl, mixed $messages): array
    {
        if (! is_array($messages)) {
            return [];
        }

        $deliveries = [];

        foreach ($messages as $message) {
            $deliveries[] = $this->delivery($queueUrl, $message);
        }

        return $deliveries;
    }

    /** @return Delivery<Receipt> */
    private function delivery(string $queueUrl, mixed $message): Delivery
    {
        if (! is_array($message)) {
            throw new UnexpectedValueException('SQS returned an invalid message delivery.');
        }

        $attributes = $this->messageMap($message, 'Attributes');
        $sentTimestamp = $this->optionalString($attributes, 'SentTimestamp');
        $receiveCount = $this->optionalString($attributes, 'ApproximateReceiveCount');

        return new Delivery(
            body: $this->requiredMessageString($message, 'Body'),
            receipt: new Receipt(
                $queueUrl,
                $this->requiredMessageString($message, 'ReceiptHandle'),
            ),
            headers: $this->messageHeaders($this->messageMap($message, 'MessageAttributes')),
            transportMessageId: $this->optionalString($message, 'MessageId'),
            transportPublishedAt: $sentTimestamp !== null && ctype_digit($sentTimestamp)
                ? CarbonImmutable::createFromTimestampMsUTC((int) $sentTimestamp)
                : null,
            redelivered: $receiveCount !== null && ctype_digit($receiveCount)
                ? (int) $receiveCount > 1
                : null,
            orderingKey: $this->optionalString($attributes, 'MessageGroupId'),
        );
    }

    /** @param  array<array-key, mixed>  $values */
    private function optionalString(array $values, string $key): ?string
    {
        $value = $values[$key] ?? null;

        return is_string($value) ? $value : null;
    }

    /**
     * @param  array<array-key, mixed>  $message
     */
    private function requiredMessageString(array $message, string $key): string
    {
        $value = $message[$key] ?? null;

        if (! is_string($value) || $value === '') {
            throw new UnexpectedValueException('SQS returned a delivery without a body or receipt handle.');
        }

        return $value;
    }

    /**
     * @param  array<array-key, mixed>  $message
     * @return array<array-key, mixed>
     */
    private function messageMap(array $message, string $key): array
    {
        $value = $message[$key] ?? null;

        return is_array($value) ? $value : [];
    }

    /**
     * @param  array<array-key, mixed>  $attributes
     * @return array<string, mixed>
     */
    private function messageHeaders(array $attributes): array
    {
        $headers = [];

        foreach ($attributes as $name => $attribute) {
            if (! is_string($name)) {
                continue;
            }
            if (! is_array($attribute)) {
                continue;
            }
            $headers[$name] = $attribute['StringValue']
                ?? $attribute['BinaryValue']
                ?? $attribute;
        }

        return $headers;
    }

    /**
     * @param  non-empty-list<Delivery<Receipt>>  $deliveries
     * @param  Closure(string, non-empty-list<Delivery<Receipt>>): PromiseInterface  $sendChunk
     * @param  Closure(list<Delivery<Receipt>>, ?Throwable): void  $complete
     */
    private function settleBatch(
        array $deliveries,
        string $operation,
        Closure $sendChunk,
        Closure $complete,
    ): void {
        $chunks = $this->settlementChunks($deliveries);
        $settlement = new PendingBatchSettlement(count($chunks), $complete);

        foreach ($chunks as $chunk) {
            $this->sendSettlementChunk(
                $chunk['queue_url'],
                $chunk['deliveries'],
                $operation,
                $sendChunk,
                $settlement,
                attempt: 0,
            );
        }
    }

    /**
     * @param  non-empty-list<Delivery<Receipt>>  $deliveries
     * @return non-empty-list<array{queue_url: string, deliveries: non-empty-list<Delivery<Receipt>>}>
     */
    private function settlementChunks(array $deliveries): array
    {
        /** @var array<string, non-empty-list<Delivery<Receipt>>> $grouped */
        $grouped = [];

        foreach ($deliveries as $delivery) {
            $grouped[$delivery->receipt->queueUrl][] = $delivery;
        }

        $chunks = [];

        foreach ($grouped as $queueUrl => $group) {
            foreach (array_chunk($group, self::MAX_SETTLEMENT_BATCH_SIZE) as $chunk) {
                $chunks[] = [
                    'queue_url' => $queueUrl,
                    'deliveries' => $chunk,
                ];
            }
        }

        /** @var non-empty-list<array{queue_url: string, deliveries: non-empty-list<Delivery<Receipt>>}> $chunks */
        return $chunks;
    }

    /**
     * @param  non-empty-list<Delivery<Receipt>>  $deliveries
     * @param  Closure(string, non-empty-list<Delivery<Receipt>>): PromiseInterface  $sendChunk
     */
    private function sendSettlementChunk(
        string $queueUrl,
        array $deliveries,
        string $operation,
        Closure $sendChunk,
        PendingBatchSettlement $settlement,
        int $attempt,
    ): void {
        try {
            $promise = $sendChunk($queueUrl, $deliveries);
        } catch (Throwable $exception) {
            $settlement->recordFailure($exception);
            $settlement->finishChunk();

            return;
        }

        $this->consumerReactor->track(
            $promise,
            function (ResultInterface $result) use (
                $queueUrl,
                $deliveries,
                $operation,
                $sendChunk,
                $settlement,
                $attempt,
            ): void {
                $this->handleSettlementChunkResult(
                    $result,
                    $queueUrl,
                    $deliveries,
                    $operation,
                    $sendChunk,
                    $settlement,
                    $attempt,
                );
            },
            function (Throwable $exception) use ($settlement): void {
                $settlement->recordFailure($exception);
                $settlement->finishChunk();
            },
        );
    }

    /**
     * @param  non-empty-list<Delivery<Receipt>>  $deliveries
     * @param  Closure(string, non-empty-list<Delivery<Receipt>>): PromiseInterface  $sendChunk
     */
    private function handleSettlementChunkResult(
        ResultInterface $result,
        string $queueUrl,
        array $deliveries,
        string $operation,
        Closure $sendChunk,
        PendingBatchSettlement $settlement,
        int $attempt,
    ): void {
        $outcome = $this->parseSettlementChunkResult($result, $deliveries, $operation, $attempt);

        if ($outcome['settled'] !== []) {
            $settlement->recordSettled($outcome['settled']);
        }

        if ($outcome['failure'] instanceof Throwable) {
            $settlement->recordFailure($outcome['failure']);
        }

        if ($outcome['retryable'] !== []) {
            $settlement->startRetry();
            $this->scheduleSettlementRetry(
                $queueUrl,
                $outcome['retryable'],
                $operation,
                $sendChunk,
                $settlement,
                $attempt,
            );
        }

        $settlement->finishChunk();
    }

    /**
     * @param  non-empty-list<Delivery<Receipt>>  $deliveries
     * @return array{
     *     settled: list<Delivery<Receipt>>,
     *     retryable: list<Delivery<Receipt>>,
     *     failure: ?UnexpectedValueException,
     * }
     */
    private function parseSettlementChunkResult(
        ResultInterface $result,
        array $deliveries,
        string $operation,
        int $attempt,
    ): array {
        $handled = [];
        $settled = [];
        $retryable = [];
        $failure = null;

        foreach ($this->arrayList($result->get('Successful')) as $entry) {
            $index = $this->batchEntryIndex($entry['Id'] ?? null, $deliveries);

            if ($index === null || isset($handled[$index])) {
                continue;
            }

            $handled[$index] = true;
            $settled[] = $deliveries[$index];
        }

        foreach ($this->arrayList($result->get('Failed')) as $entry) {
            $index = $this->batchEntryIndex($entry['Id'] ?? null, $deliveries);

            if ($index === null || isset($handled[$index])) {
                continue;
            }

            $handled[$index] = true;

            if (($entry['SenderFault'] ?? true) === false && $attempt < self::MAX_PARTIAL_FAILURE_RETRIES) {
                $retryable[] = $deliveries[$index];

                continue;
            }

            $failure ??= $this->batchEntryFailure($operation, $entry);
        }

        if (count($handled) < count($deliveries)) {
            $failure ??= new UnexpectedValueException("SQS $operation did not report the outcome of every delivery.");
        }

        return [
            'settled' => $settled,
            'retryable' => $retryable,
            'failure' => $failure,
        ];
    }

    /**
     * @param  non-empty-list<Delivery<Receipt>>  $deliveries
     */
    private function deleteBatchChunk(string $queueUrl, array $deliveries): PromiseInterface
    {
        $entries = [];

        foreach ($deliveries as $index => $delivery) {
            $entries[] = [
                'Id' => (string) $index,
                'ReceiptHandle' => $delivery->receipt->handle,
            ];
        }

        return $this->sqs->deleteMessageBatchAsync([
            'QueueUrl' => $queueUrl,
            'Entries' => $entries,
        ]);
    }

    /**
     * @param  non-empty-list<Delivery<Receipt>>  $deliveries
     */
    private function releaseBatchChunk(string $queueUrl, array $deliveries): PromiseInterface
    {
        $entries = [];

        foreach ($deliveries as $index => $delivery) {
            $entries[] = [
                'Id' => (string) $index,
                'ReceiptHandle' => $delivery->receipt->handle,
                'VisibilityTimeout' => 0,
            ];
        }

        return $this->sqs->changeMessageVisibilityBatchAsync([
            'QueueUrl' => $queueUrl,
            'Entries' => $entries,
        ]);
    }

    /**
     * @param  non-empty-list<Delivery<Receipt>>  $deliveries
     * @param  Closure(string, non-empty-list<Delivery<Receipt>>): PromiseInterface  $sendChunk
     */
    private function scheduleSettlementRetry(
        string $queueUrl,
        array $deliveries,
        string $operation,
        Closure $sendChunk,
        PendingBatchSettlement $settlement,
        int $attempt,
    ): void {
        $delay = self::PARTIAL_FAILURE_BASE_DELAY_SECONDS * (2 ** $attempt);

        $this->settlementRetries[] = [
            'due_at' => $this->now() + $delay,
            'queue_url' => $queueUrl,
            'deliveries' => $deliveries,
            'operation' => $operation,
            'send' => $sendChunk,
            'settlement' => $settlement,
            'attempt' => $attempt + 1,
        ];
    }

    private function startDueSettlementRetries(): void
    {
        if ($this->settlementRetries === []) {
            return;
        }

        $now = $this->now();
        $retries = $this->settlementRetries;
        $this->settlementRetries = [];

        foreach ($retries as $retry) {
            if ($retry['due_at'] > $now) {
                $this->settlementRetries[] = $retry;

                continue;
            }

            $this->sendSettlementChunk(
                $retry['queue_url'],
                $retry['deliveries'],
                $retry['operation'],
                $retry['send'],
                $retry['settlement'],
                $retry['attempt'],
            );
        }
    }

    private function nextSettlementRetryDelayMicroseconds(): ?int
    {
        if ($this->settlementRetries === []) {
            return null;
        }

        $dueAt = min(array_column($this->settlementRetries, 'due_at'));

        return (int) max(0, ($dueAt - $this->now()) * 1_000_000);
    }

    /**
     * @param  non-empty-list<Delivery<Receipt>>  $deliveries
     */
    private function batchEntryIndex(mixed $id, array $deliveries): ?int
    {
        if (! is_string($id) || ! ctype_digit($id)) {
            return null;
        }

        $index = (int) $id;

        if ((string) $index !== $id || ! array_key_exists($index, $deliveries)) {
            return null;
        }

        return $index;
    }

    /**
     * @param  array<array-key, mixed>  $entry
     */
    private function batchEntryFailure(string $operation, array $entry): UnexpectedValueException
    {
        $code = $this->optionalString($entry, 'Code') ?? 'UnknownError';
        $message = $this->optionalString($entry, 'Message');
        $details = $message !== null && $message !== ''
            ? "SQS $operation failed with [$code]: $message"
            : "SQS $operation failed with [$code].";

        return new UnexpectedValueException($details);
    }

    /**
     * @return list<array<array-key, mixed>>
     */
    private function arrayList(mixed $value): array
    {
        if (! is_array($value)) {
            return [];
        }

        return array_values(array_filter($value, is_array(...)));
    }

    protected function now(): float
    {
        return microtime(true);
    }
}
