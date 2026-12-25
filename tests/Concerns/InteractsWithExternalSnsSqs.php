<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Tests\Concerns;

use Aws\Exception\AwsException;
use Aws\Sns\SnsClient;
use Aws\Sqs\SqsClient;
use RuntimeException;
use Spoolrail\Spoolrail\SnsSqs\ConnectionConfig;
use Spoolrail\Spoolrail\SnsSqs\ResourceName;
use Spoolrail\Spoolrail\SpoolrailManager;
use Throwable;

trait InteractsWithExternalSnsSqs
{
    use InteractsWithExternalServices;

    protected ConnectionConfig $externalSnsSqsConfig;

    protected SnsClient $externalSns;

    protected SqsClient $externalSqs;

    protected function setUpInteractsWithExternalSnsSqs(): void
    {
        $this->setUpExternalTestEnvironment();

        config()->set('spoolrail.connections.snssqs', $this->externalSnsSqsConnection());

        $this->externalSnsSqsConfig = new ConnectionConfig(
            'snssqs',
            config('spoolrail.connections.snssqs'),
        );
        $options = $this->externalSnsSqsConfig->singleAttemptClientOptions();
        $this->externalSns = new SnsClient($options);
        $this->externalSqs = new SqsClient($options);

        $this->deleteExternalSnsSqsResources();
    }

    protected function tearDownInteractsWithExternalSnsSqs(): void
    {
        app(SpoolrailManager::class)->forgetConnection('snssqs');

        $failures = [
            ...$this->deleteTrackedExternalSnsSqsResources(),
            ...$this->deleteExternalSnsSqsResources(throwOnFailure: false),
        ];

        if ($failures !== []) {
            throw new RuntimeException(
                'AWS external cleanup failed: '.$failures[0]->getMessage(),
                previous: $failures[0],
            );
        }
    }

    protected function externalSnsTopicArn(?string $topic = null, bool $fifo = true): string
    {
        $config = $fifo === $this->externalSnsSqsConfig->fifo()
            ? $this->externalSnsSqsConfig
            : new ConnectionConfig('snssqs', [
                ...config('spoolrail.connections.snssqs'),
                'fifo' => $fifo,
            ]);

        return ResourceName::topicArn($config, $topic ?? $this->externalTopic);
    }

    protected function externalSqsQueueName(?string $subscription = null, bool $fifo = true): string
    {
        return ResourceName::queue(
            $this->externalPrefix,
            $subscription ?? $this->externalSubscription,
            $fifo,
        );
    }

    /**
     * @return array<string, string>
     */
    protected function externalSnsTopicAttributes(?string $topic = null, bool $fifo = true): array
    {
        return $this->externalSns->getTopicAttributes([
            'TopicArn' => $this->externalSnsTopicArn($topic, $fifo),
        ])->get('Attributes') ?? [];
    }

    protected function externalSnsTopicExists(?string $topic = null, bool $fifo = true): bool
    {
        try {
            $this->externalSnsTopicAttributes($topic, $fifo);

            return true;
        } catch (AwsException $exception) {
            if ($exception->getStatusCode() === 404 || str_contains((string) $exception->getAwsErrorCode(), 'NotFound')) {
                return false;
            }

            throw $exception;
        }
    }

    /**
     * @return array<string, string>
     */
    protected function externalSqsQueueAttributes(?string $subscription = null, bool $fifo = true): array
    {
        return $this->externalSqs->getQueueAttributes([
            'QueueUrl' => $this->externalSqsQueueUrl($subscription, $fifo),
            'AttributeNames' => ['All'],
        ])->get('Attributes') ?? [];
    }

    protected function externalSqsQueueExists(?string $subscription = null, bool $fifo = true): bool
    {
        try {
            $this->externalSqsQueueUrl($subscription, $fifo);

            return true;
        } catch (AwsException $exception) {
            if (
                $exception->getStatusCode() === 404
                || in_array($exception->getAwsErrorCode(), ['AWS.SimpleQueueService.NonExistentQueue', 'QueueDoesNotExist'], true)
            ) {
                return false;
            }

            throw $exception;
        }
    }

    protected function externalSqsQueueUrl(?string $subscription = null, bool $fifo = true): string
    {
        return (string) $this->externalSqs->getQueueUrl([
            'QueueName' => $this->externalSqsQueueName($subscription, $fifo),
            'QueueOwnerAWSAccountId' => $this->externalSnsSqsConfig->accountId(),
        ])->get('QueueUrl');
    }

    /**
     * @return array<string, mixed>
     */
    private function externalSnsSqsConnection(): array
    {
        return [
            'driver' => 'snssqs',
            'key' => $this->requiredExternalEnvironment('AWS_ACCESS_KEY_ID'),
            'secret' => $this->requiredExternalEnvironment('AWS_SECRET_ACCESS_KEY'),
            'region' => $this->requiredExternalEnvironment('AWS_DEFAULT_REGION'),
            'account_id' => $this->requiredExternalEnvironment('AWS_ACCOUNT_ID'),
            'endpoint' => null,
            'fifo' => true,
            'connection_timeout' => 3,
            'request_timeout' => 60,
        ];
    }

    protected function waitUntilExternalSqsQueueAttributeEquals(
        string $attribute,
        string $expected,
        ?string $subscription = null,
        bool $fifo = true,
    ): void {
        $this->runExternalOperationWithin(75, function () use ($attribute, $expected, $subscription, $fifo): void {
            while (true) {
                $attributes = $this->externalSqsQueueAttributes($subscription, $fifo);

                if (($attributes[$attribute] ?? null) === $expected) {
                    return;
                }

                usleep(500_000);
            }
        });
    }

    protected function waitUntilExternalSqsQueueAbsent(
        ?string $subscription = null,
        bool $fifo = true,
    ): void {
        $this->runExternalOperationWithin(75, function () use ($subscription, $fifo): void {
            while ($this->externalSqsQueueExists($subscription, $fifo)) {
                usleep(500_000);
            }
        });
    }

    /**
     * @return list<Throwable>
     */
    private function deleteTrackedExternalSnsSqsResources(): array
    {
        $failures = [];

        foreach (array_unique($this->externalTopics) as $topic) {
            foreach ([true, false] as $fifo) {
                try {
                    $this->externalSns->deleteTopic([
                        'TopicArn' => $this->externalSnsTopicArn($topic, $fifo),
                    ]);
                } catch (AwsException $exception) {
                    if ($exception->getStatusCode() !== 404 && ! str_contains((string) $exception->getAwsErrorCode(), 'NotFound')) {
                        $failures[] = $exception;
                    }
                } catch (Throwable $exception) {
                    $failures[] = $exception;
                }
            }
        }

        foreach (array_unique($this->externalSubscriptions) as $subscription) {
            foreach ([true, false] as $fifo) {
                try {
                    $queueUrl = $this->externalSqsQueueUrl($subscription, $fifo);
                    $this->externalSqs->deleteQueue(['QueueUrl' => $queueUrl]);
                } catch (AwsException $exception) {
                    if (
                        $exception->getStatusCode() !== 404
                        && ! in_array($exception->getAwsErrorCode(), ['AWS.SimpleQueueService.NonExistentQueue', 'QueueDoesNotExist'], true)
                    ) {
                        $failures[] = $exception;
                    }
                } catch (Throwable $exception) {
                    $failures[] = $exception;
                }
            }
        }

        return $failures;
    }

    /**
     * @return list<Throwable>
     */
    private function deleteExternalSnsSqsResources(bool $throwOnFailure = true): array
    {
        $failures = [];

        try {
            $topicArns = $this->externalSnsTopicArns();
        } catch (Throwable $exception) {
            $failures[] = $exception;
            $topicArns = [];
        }

        foreach ($topicArns as $topicArn) {
            try {
                $this->externalSns->deleteTopic(['TopicArn' => $topicArn]);
            } catch (Throwable $exception) {
                $failures[] = $exception;
            }
        }

        try {
            $queueUrls = $this->externalSqsQueueUrls();
        } catch (Throwable $exception) {
            $failures[] = $exception;
            $queueUrls = [];
        }

        foreach ($queueUrls as $queueUrl) {
            try {
                $this->externalSqs->deleteQueue(['QueueUrl' => $queueUrl]);
            } catch (Throwable $exception) {
                if (
                    $exception instanceof AwsException
                    && in_array($exception->getAwsErrorCode(), ['AWS.SimpleQueueService.NonExistentQueue', 'QueueDoesNotExist'], true)
                ) {
                    continue;
                }

                $failures[] = $exception;
            }
        }

        if ($throwOnFailure && $failures !== []) {
            throw new RuntimeException(
                'AWS external cleanup failed: '.$failures[0]->getMessage(),
                previous: $failures[0],
            );
        }

        return $failures;
    }

    /**
     * @return list<string>
     */
    private function externalSnsTopicArns(): array
    {
        $topicArns = [];

        foreach ($this->externalSns->getPaginator('ListTopics') as $result) {
            foreach ($result->get('Topics') ?? [] as $topic) {
                $topicArn = is_array($topic) ? ($topic['TopicArn'] ?? null) : null;
                $name = is_string($topicArn) ? strrchr($topicArn, ':') : false;

                if (
                    is_string($topicArn)
                    && is_string($name)
                    && str_starts_with(substr($name, 1), $this->externalResourceStem)
                ) {
                    $topicArns[] = $topicArn;
                }
            }
        }

        return $topicArns;
    }

    /**
     * @return list<string>
     */
    private function externalSqsQueueUrls(): array
    {
        $queueUrls = [];

        foreach ($this->externalSqs->getPaginator('ListQueues', [
            'QueueNamePrefix' => $this->externalResourceStem,
        ]) as $result) {
            foreach ($result->get('QueueUrls') ?? [] as $queueUrl) {
                $path = is_string($queueUrl) ? parse_url($queueUrl, PHP_URL_PATH) : null;
                $name = is_string($path) ? basename($path) : null;

                if (
                    is_string($queueUrl)
                    && is_string($name)
                    && str_starts_with($name, $this->externalResourceStem)
                ) {
                    $queueUrls[] = $queueUrl;
                }
            }
        }

        return $queueUrls;
    }
}
