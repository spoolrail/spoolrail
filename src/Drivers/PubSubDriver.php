<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Drivers;

use Carbon\CarbonImmutable;
use Closure;
use DomainException;
use Google\ApiCore\ApiException;
use Google\Cloud\Core\Exception\ServiceException;
use Google\Cloud\PubSub\PubSubClient;
use Google\Cloud\PubSub\V1\AcknowledgeRequest;
use Google\Cloud\PubSub\V1\Client\SubscriberClient;
use Google\Cloud\PubSub\V1\ModifyAckDeadlineRequest;
use Google\Cloud\PubSub\V1\PubsubMessage;
use Google\Cloud\PubSub\V1\PullRequest;
use Google\Cloud\PubSub\V1\PullResponse;
use Google\Cloud\PubSub\V1\ReceivedMessage;
use Google\Rpc\Code;
use GuzzleHttp\Handler\CurlMultiHandler;
use InvalidArgumentException;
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
use Spoolrail\Spoolrail\PubSub\AcknowledgmentBatch;
use Spoolrail\Spoolrail\PubSub\ConnectionConfig;
use Spoolrail\Spoolrail\PubSub\Receipt;
use Spoolrail\Spoolrail\PubSub\ResourceName;
use Spoolrail\Spoolrail\Subscriptions\GuzzleConsumerReactor;
use Spoolrail\Spoolrail\Subscriptions\Subscription;
use Spoolrail\Spoolrail\Topology\OwnershipPrefix;
use Throwable;
use UnexpectedValueException;

/**
 * @implements CanBatchSettlement<Receipt>
 * @implements Driver<Receipt>
 */
class PubSubDriver implements CanBatchSettlement, CanClose, CanManageTopology, CanWaitForConsumerIo, Driver
{
    private const string DEFAULT_ORDERING_KEY = 'spoolrail';

    private const int SETTLEMENT_BATCH_SIZE = 100;

    private const int MAX_SETTLEMENT_ACK_IDS = 1_000;

    private const int MAX_SETTLEMENT_REQUEST_BYTES = 400_000;

    private const string EXACTLY_ONCE_ACKID_FAILURE = 'EXACTLY_ONCE_ACKID_FAILURE';

    private const string TRANSIENT_FAILURE_PREFIX = 'TRANSIENT_FAILURE';

    /**
     * @var list<array{
     *     due_at: float,
     *     batch: AcknowledgmentBatch,
     *     entries: non-empty-list<array{receipt: Receipt, started_at: float}>,
     *     attempt: int
     * }>
     */
    private array $acknowledgmentRetries = [];

    private GuzzleConsumerReactor $consumerReactor;

    private bool $closing = false;

    public function __construct(
        private ConnectionConfig $config,
        private PubSubClient $publisher,
        private SubscriberClient $subscriber,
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
            $publication = $this->publication($body, $headers, $orderingKey);
            $result = $this->publisher->topic(ResourceName::topic($topic))->publish($publication, [
                'timeoutMillis' => $this->config->publishTimeout() * 1_000,
            ]);
        } catch (ConfigurationException|InvalidMessageException $exception) {
            throw $exception;
        } catch (DomainException|InvalidArgumentException $exception) {
            throw PublicationException::notSent($exception);
        } catch (ServiceException $exception) {
            throw $this->publicationFailure($exception);
        } catch (Throwable $exception) {
            throw PublicationException::outcomeUnknown($exception);
        }

        if (! $this->publicationWasAccepted($result)) {
            throw PublicationException::outcomeUnknown(
                new UnexpectedValueException('Google Pub/Sub returned no message ID.'),
            );
        }
    }

    public function receive(
        string $subscription,
        Closure $received,
        Closure $fail,
    ): void {
        $subscriptionPath = $this->subscriptionPath($subscription);

        try {
            // Production Pub/Sub ends empty REST pulls with 200 OK well before the SDK's 60s timeout
            // (unlike the local emulator), so timeouts signal real failures and stay on $fail.
            $promise = $this->subscriber->pullAsync($this->pullRequest($subscriptionPath));
        } catch (Throwable $exception) {
            $fail($exception);

            return;
        }

        $this->consumerReactor->track(
            $promise,
            function (mixed $response) use ($subscriptionPath, $received, $fail): void {
                try {
                    $deliveries = $this->deliveries(
                        $subscriptionPath,
                        $this->pullResponse($response),
                    );
                } catch (Throwable $exception) {
                    $fail($exception);

                    return;
                }

                if ($this->closing && $deliveries !== []) {
                    $this->releaseBatch(
                        array_column($deliveries, 'receipt'),
                        static function (): void {},
                        static function (): void {},
                    );

                    return;
                }

                $received($deliveries);
            },
            $fail,
        );
    }

    private function pullRequest(string $subscriptionPath): PullRequest
    {
        return PullRequest::buildFromSubscriptionMaxMessages(
            $subscriptionPath,
            $this->config->receiveBatchSize(),
        );
    }

    private function pullResponse(mixed $response): PullResponse
    {
        if (! $response instanceof PullResponse) {
            throw new UnexpectedValueException('Google Pub/Sub returned an invalid pull response.');
        }

        return $response;
    }

    public function settlementBatchSize(): int
    {
        return self::SETTLEMENT_BATCH_SIZE;
    }

    /**
     * @param  Receipt  $receipt
     */
    public function acknowledge(
        mixed $receipt,
        Closure $acknowledged,
        Closure $fail,
    ): void {
        $this->acknowledgeBatch(
            [$receipt],
            static function (array $settled, ?Throwable $failure) use ($acknowledged, $fail): void {
                if ($failure instanceof Throwable) {
                    $fail($failure);

                    return;
                }

                $acknowledged();
            },
        );
    }

    /**
     * @param  non-empty-list<Receipt>  $receipts
     * @param  Closure(list<Receipt>, ?Throwable): void  $settled
     */
    public function acknowledgeBatch(
        array $receipts,
        Closure $settled,
    ): void {
        $chunks = $this->settlementChunks($receipts);
        $now = $this->now();
        $batch = new AcknowledgmentBatch(count($chunks), $settled);

        foreach ($chunks as $chunk) {
            $entries = array_map(
                static fn (Receipt $receipt): array => [
                    'receipt' => $receipt,
                    'started_at' => $receipt->receivedAt ?? $now,
                ],
                $chunk,
            );

            $this->attemptAcknowledgeChunk($batch, $entries, attempt: 0);
        }
    }

    /**
     * @param  Receipt  $receipt
     */
    public function release(
        mixed $receipt,
        Closure $released,
        Closure $fail,
    ): void {
        $this->releaseBatch([$receipt], $released, $fail);
    }

    /**
     * @param  non-empty-list<Receipt>  $receipts
     * @param  Closure(): void  $released
     * @param  Closure(Throwable): void  $fail
     */
    public function releaseBatch(
        array $receipts,
        Closure $released,
        Closure $fail,
    ): void {
        $chunks = $this->settlementChunks($receipts);
        $pending = count($chunks);
        $failure = null;

        $finish = static function (?Throwable $exception = null) use (
            &$pending,
            &$failure,
            $released,
            $fail,
        ): void {
            if ($exception instanceof Throwable) {
                $failure ??= $exception;
            }

            $pending--;

            if ($pending > 0) {
                return;
            }

            if ($failure instanceof Throwable) {
                $fail($failure);

                return;
            }

            $released();
        };

        foreach ($chunks as $chunk) {
            try {
                $promise = $this->subscriber->modifyAckDeadlineAsync(
                    ModifyAckDeadlineRequest::build(
                        $chunk[0]->subscriptionPath,
                        $this->ackIds($chunk),
                        0,
                    ),
                );
            } catch (Throwable $exception) {
                $finish($exception);

                continue;
            }

            $this->consumerReactor->track(
                $promise,
                static function () use ($finish): void {
                    $finish();
                },
                static function (Throwable $exception) use ($finish): void {
                    $finish($exception);
                },
            );
        }
    }

    public function waitForConsumerIo(): void
    {
        $this->startDueAcknowledgmentRetries();
        $this->consumerReactor->wait($this->nextRetryDelayMicroseconds());
        $this->startDueAcknowledgmentRetries();
    }

    public function close(): void
    {
        $this->closing = true;
        $this->consumerReactor->awaitPending();
        $this->consumerReactor->cancelPending();
        $this->acknowledgmentRetries = [];
        $this->closing = false;

        try {
            $this->subscriber->close();
        } catch (Throwable) {
            // Closing must stay safe during cleanup and teardown.
        }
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
     * @return array<string, mixed>
     */
    private function publication(
        string $body,
        array $headers,
        ?string $orderingKey,
    ): array {
        $publication = ['data' => $body];

        if ($headers !== []) {
            $publication['attributes'] = $headers;
        }

        if ($orderingKey !== null) {
            $publication['orderingKey'] = $orderingKey;
        } elseif ($this->config->messageOrdering()) {
            $publication['orderingKey'] = self::DEFAULT_ORDERING_KEY;
        }

        return $publication;
    }

    private function publicationFailure(ServiceException $exception): PublicationException
    {
        if ($exception->getCode() === Code::RESOURCE_EXHAUSTED) {
            return PublicationException::notSent($exception);
        }

        if (in_array($exception->getCode(), [
            Code::INVALID_ARGUMENT,
            Code::NOT_FOUND,
            Code::ALREADY_EXISTS,
            Code::PERMISSION_DENIED,
            Code::FAILED_PRECONDITION,
            Code::OUT_OF_RANGE,
            Code::UNIMPLEMENTED,
            Code::UNAUTHENTICATED,
        ], true)) {
            return PublicationException::rejected($exception);
        }

        return PublicationException::outcomeUnknown($exception);
    }

    private function publicationWasAccepted(mixed $result): bool
    {
        if (! is_array($result)) {
            return false;
        }

        $messageIds = $result['messageIds'] ?? null;

        return is_array($messageIds)
            && isset($messageIds[0])
            && is_string($messageIds[0])
            && $messageIds[0] !== '';
    }

    private function subscriptionPath(string $subscription): string
    {
        return SubscriberClient::subscriptionName(
            $this->config->projectId(),
            ResourceName::subscription(
                $this->ownershipPrefix->current(),
                $subscription,
            ),
        );
    }

    /**
     * @return list<Delivery<Receipt>>
     */
    private function deliveries(
        string $subscriptionPath,
        PullResponse $response,
    ): array {
        $receivedAt = $this->now();
        $deliveries = [];

        foreach ($response->getReceivedMessages() as $received) {
            $deliveries[] = $this->delivery($subscriptionPath, $received, $receivedAt);
        }

        return $deliveries;
    }

    /** @return Delivery<Receipt> */
    private function delivery(
        string $subscriptionPath,
        ReceivedMessage $received,
        float $receivedAt,
    ): Delivery {
        $ackId = $received->getAckId();
        $message = $received->getMessage();

        if ($ackId === '' || $message === null) {
            throw new UnexpectedValueException('Google Pub/Sub returned an invalid message delivery.');
        }

        return new Delivery(
            body: $message->getData(),
            receipt: new Receipt($subscriptionPath, $ackId, $receivedAt),
            headers: $this->headers($message),
            transportMessageId: $this->optionalString($message->getMessageId()),
            transportPublishedAt: $this->publishedAt($message),
            redelivered: $this->redelivered($received->getDeliveryAttempt()),
            orderingKey: $this->optionalString($message->getOrderingKey()),
        );
    }

    /** @return array<string, string> */
    private function headers(PubsubMessage $message): array
    {
        $headers = [];

        foreach ($message->getAttributes() as $key => $value) {
            if (is_string($key) && is_string($value)) {
                $headers[$key] = $value;
            }
        }

        return $headers;
    }

    private function optionalString(string $value): ?string
    {
        return $value === '' ? null : $value;
    }

    private function publishedAt(PubsubMessage $message): ?CarbonImmutable
    {
        $publishedAt = $message->getPublishTime();

        return $publishedAt === null
            ? null
            : CarbonImmutable::instance($publishedAt->toDateTime());
    }

    private function redelivered(int $deliveryAttempt): ?bool
    {
        if ($deliveryAttempt === 0) {
            return null;
        }

        return $deliveryAttempt > 1;
    }

    /**
     * @param  non-empty-list<Receipt>  $receipts
     * @return non-empty-list<non-empty-list<Receipt>>
     */
    private function settlementChunks(array $receipts): array
    {
        $chunks = [];
        $chunk = [];
        $chunkBytes = 0;
        $chunkSubscription = null;

        foreach ($receipts as $receipt) {
            $entryBytes = strlen($receipt->ackId) + 3;

            if (
                $chunk !== []
                && (
                    $receipt->subscriptionPath !== $chunkSubscription
                    || count($chunk) >= self::MAX_SETTLEMENT_ACK_IDS
                    || $chunkBytes + $entryBytes > self::MAX_SETTLEMENT_REQUEST_BYTES
                )
            ) {
                $chunks[] = $chunk;
                $chunk = [];
                $chunkBytes = 0;
            }

            $chunk[] = $receipt;
            $chunkBytes += $entryBytes;
            $chunkSubscription = $receipt->subscriptionPath;
        }

        $chunks[] = $chunk;

        return $chunks;
    }

    /**
     * @param  non-empty-list<Receipt>  $receipts
     * @return non-empty-list<string>
     */
    private function ackIds(array $receipts): array
    {
        return array_map(
            static fn (Receipt $receipt): string => $receipt->ackId,
            $receipts,
        );
    }

    /**
     * @param  non-empty-list<array{receipt: Receipt, started_at: float}>  $entries
     */
    private function attemptAcknowledgeChunk(
        AcknowledgmentBatch $batch,
        array $entries,
        int $attempt,
    ): void {
        $receipts = array_column($entries, 'receipt');

        try {
            $promise = $this->subscriber->acknowledgeAsync(
                AcknowledgeRequest::build(
                    $entries[0]['receipt']->subscriptionPath,
                    $this->ackIds($receipts),
                ),
            );
        } catch (Throwable $exception) {
            $this->handleAcknowledgeChunkFailure($batch, $entries, $attempt, $exception);

            return;
        }

        $this->consumerReactor->track(
            $promise,
            static function () use ($batch, $receipts): void {
                $batch->recordSettled($receipts);
                $batch->finishOperation();
            },
            function (Throwable $exception) use ($batch, $entries, $attempt): void {
                $this->handleAcknowledgeChunkFailure($batch, $entries, $attempt, $exception);
            },
        );
    }

    /**
     * @param  non-empty-list<array{receipt: Receipt, started_at: float}>  $entries
     */
    private function handleAcknowledgeChunkFailure(
        AcknowledgmentBatch $batch,
        array $entries,
        int $attempt,
        Throwable $exception,
    ): void {
        $delay = min(64, 2 ** $attempt);
        $now = $this->now();
        $exactlyOnceMetadata = $this->exactlyOnceAckIdFailureMetadata($exception);

        if ($exactlyOnceMetadata !== null) {
            $this->retryExactlyOnceAckIdFailures(
                $batch,
                $entries,
                $attempt,
                $exception,
                $exactlyOnceMetadata,
                $now,
                $delay,
            );

            return;
        }

        if ($this->isTransientAcknowledgmentException($exception)) {
            $this->retryTransientChunkFailures(
                $batch,
                $entries,
                $attempt,
                $exception,
                $now,
                $delay,
            );

            return;
        }

        $batch->recordFailure($exception);
        $batch->finishOperation();
    }

    /**
     * @return array<array-key, mixed>|null
     */
    private function exactlyOnceAckIdFailureMetadata(Throwable $exception): ?array
    {
        if (
            ! $this->config->exactlyOnce()
            || ! $exception instanceof ApiException
            || $exception->getCode() !== Code::INVALID_ARGUMENT
            || $exception->getReason() !== self::EXACTLY_ONCE_ACKID_FAILURE
        ) {
            return null;
        }

        $metadata = $exception->getErrorInfoMetadata();

        return is_array($metadata) && $metadata !== [] ? $metadata : null;
    }

    /**
     * @param  non-empty-list<array{receipt: Receipt, started_at: float}>  $entries
     * @param  array<array-key, mixed>  $metadata
     */
    private function retryExactlyOnceAckIdFailures(
        AcknowledgmentBatch $batch,
        array $entries,
        int $attempt,
        Throwable $exception,
        array $metadata,
        float $now,
        int|float $delay,
    ): void {
        $settled = [];
        $retryable = [];
        $hasFailure = false;

        foreach ($entries as $entry) {
            $ackId = $entry['receipt']->ackId;

            if (! array_key_exists($ackId, $metadata)) {
                $settled[] = $entry['receipt'];

                continue;
            }

            $reason = $metadata[$ackId];

            if (
                is_string($reason)
                && str_starts_with($reason, self::TRANSIENT_FAILURE_PREFIX)
                && $this->withinAcknowledgmentDeadline($entry['started_at'], $now, $delay)
            ) {
                $retryable[] = $entry;

                continue;
            }

            $hasFailure = true;
        }

        if ($settled !== []) {
            $batch->recordSettled($settled);
        }

        if ($hasFailure) {
            $batch->recordFailure($exception);
        }

        $this->scheduleRetryOrFinish($batch, $retryable, $attempt, $now, $delay);
    }

    /**
     * @param  non-empty-list<array{receipt: Receipt, started_at: float}>  $entries
     */
    private function retryTransientChunkFailures(
        AcknowledgmentBatch $batch,
        array $entries,
        int $attempt,
        Throwable $exception,
        float $now,
        int|float $delay,
    ): void {
        $retryable = [];
        $hasExpired = false;

        foreach ($entries as $entry) {
            if ($this->withinAcknowledgmentDeadline($entry['started_at'], $now, $delay)) {
                $retryable[] = $entry;
            } else {
                $hasExpired = true;
            }
        }

        if ($hasExpired) {
            $batch->recordFailure($exception);
        }

        $this->scheduleRetryOrFinish($batch, $retryable, $attempt, $now, $delay);
    }

    /**
     * @param  list<array{receipt: Receipt, started_at: float}>  $retryable
     */
    private function scheduleRetryOrFinish(
        AcknowledgmentBatch $batch,
        array $retryable,
        int $attempt,
        float $now,
        int|float $delay,
    ): void {
        if ($retryable === []) {
            $batch->finishOperation();

            return;
        }

        $this->acknowledgmentRetries[] = [
            'due_at' => $now + $delay,
            'batch' => $batch,
            'entries' => $retryable,
            'attempt' => $attempt + 1,
        ];
    }

    private function withinAcknowledgmentDeadline(
        float $startedAt,
        float $now,
        int|float $delay,
    ): bool {
        return $now + $delay - $startedAt < $this->config->acknowledgmentDeadline();
    }

    private function isTransientAcknowledgmentException(Throwable $exception): bool
    {
        if (! $exception instanceof ApiException) {
            return false;
        }

        return in_array($exception->getCode(), [
            Code::ABORTED,
            Code::CANCELLED,
            Code::DEADLINE_EXCEEDED,
            Code::INTERNAL,
            Code::RESOURCE_EXHAUSTED,
            Code::UNKNOWN,
            Code::UNAVAILABLE,
        ], true);
    }

    private function startDueAcknowledgmentRetries(): void
    {
        $now = $this->now();
        $retries = $this->acknowledgmentRetries;
        $this->acknowledgmentRetries = [];

        foreach ($retries as $retry) {
            if ($retry['due_at'] > $now) {
                $this->acknowledgmentRetries[] = $retry;

                continue;
            }

            $this->attemptAcknowledgeChunk(
                $retry['batch'],
                $retry['entries'],
                $retry['attempt'],
            );
        }
    }

    private function nextRetryDelayMicroseconds(): ?int
    {
        if ($this->acknowledgmentRetries === []) {
            return null;
        }

        $dueAt = min(array_column($this->acknowledgmentRetries, 'due_at'));

        return (int) max(0, ($dueAt - $this->now()) * 1_000_000);
    }

    protected function now(): float
    {
        return microtime(true);
    }
}
