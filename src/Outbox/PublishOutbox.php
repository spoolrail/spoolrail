<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Outbox;

use Closure;
use Illuminate\Contracts\Config\Repository;
use Illuminate\Support\Facades\Log;
use Illuminate\Support\Str;
use Spoolrail\Spoolrail\Connection;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\InvalidMessageException;
use Spoolrail\Spoolrail\Exceptions\OutboxException;
use Spoolrail\Spoolrail\SpoolrailManager;
use Spoolrail\Spoolrail\Support\ConfigValue;
use Spoolrail\Spoolrail\Support\ThrottledReporter;
use Throwable;

class PublishOutbox
{
    private bool $shouldStop = false;

    /**
     * @var array<string, Connection>
     */
    private array $connections = [];

    public function __construct(
        private SpoolrailManager $spoolrail,
        private ThrottledReporter $reporter,
        private Repository $config,
    ) {}

    /**
     * @param  (Closure(): bool)|null  $shouldContinue
     */
    public function __invoke(OutboxAssignment $assignment, ?Closure $shouldContinue = null): bool
    {
        return $this->publishAssignedLanes($assignment, $this->exceptionCooldown(), $shouldContinue);
    }

    public function stop(): void
    {
        $this->shouldStop = true;
    }

    /**
     * @param  (Closure(): bool)|null  $shouldContinue
     */
    private function publishAssignedLanes(
        OutboxAssignment $assignment,
        int $cooldown,
        ?Closure $shouldContinue,
    ): bool {
        if (! $this->canContinue($shouldContinue)) {
            return true;
        }

        $heads = OutboxPublication::query()
            ->select(['id', 'last_error'])
            ->whereIn('id', $assignment->laneHeadIds)
            ->get()
            ->all();
        [$fresh, $retries] = $this->partitionHeadsByFailure(array_values($heads));
        $failed = false;

        while (($head = $this->pullNextHead($fresh, $retries)) instanceof OutboxPublication) {
            if (! $this->canContinue($shouldContinue)) {
                break;
            }

            $publication = OutboxPublication::query()->find($head->id);

            if (! $publication instanceof OutboxPublication) {
                continue;
            }

            if (! $this->publish($publication, $cooldown, $shouldContinue)) {
                $failed = true;

                continue;
            }

            $next = OutboxPublication::nextHeadInLane(
                $publication->connection,
                $publication->topic,
                $assignment->highestPublicationId,
            );

            if ($next instanceof OutboxPublication) {
                $this->enqueue($next, $fresh, $retries);
            }
        }

        return ! $failed;
    }

    /**
     * @param  list<OutboxPublication>  $fresh
     * @param  list<OutboxPublication>  $retries
     */
    private function pullNextHead(array &$fresh, array &$retries): ?OutboxPublication
    {
        return array_shift($fresh) ?? array_shift($retries);
    }

    /**
     * @param  list<OutboxPublication>  $heads
     * @return array{list<OutboxPublication>, list<OutboxPublication>}
     */
    private function partitionHeadsByFailure(array $heads): array
    {
        usort(
            $heads,
            static fn (OutboxPublication $left, OutboxPublication $right): int => $left->id <=> $right->id,
        );

        $fresh = [];
        $retries = [];

        foreach ($heads as $head) {
            $this->enqueue($head, $fresh, $retries);
        }

        return [$fresh, $retries];
    }

    /**
     * @param  list<OutboxPublication>  $fresh
     * @param  list<OutboxPublication>  $retries
     */
    private function enqueue(OutboxPublication $head, array &$fresh, array &$retries): void
    {
        if ($head->last_error === null) {
            $fresh[] = $head;

            return;
        }

        $retries[] = $head;
    }

    /**
     * @param  (Closure(): bool)|null  $shouldContinue
     */
    private function publish(
        OutboxPublication $publication,
        int $cooldown,
        ?Closure $shouldContinue,
    ): bool {
        try {
            if (! is_array($publication->message)) {
                throw InvalidMessageException::mustBeObject();
            }

            $headers = $this->storedHeaders($publication->headers);

            $this->connection($publication->connection)->publishStored(
                $publication->topic,
                json_encode($publication->message, JSON_THROW_ON_ERROR),
                $headers,
                $publication->ordering_key,
                fn (): bool => $this->canContinue($shouldContinue),
            );
        } catch (Throwable $exception) {
            $this->recordFailure($publication, $exception);
            $this->report($publication, $exception, $cooldown);

            return false;
        }

        try {
            $publication->delete();
        } catch (Throwable $exception) {
            $this->reportDeletionFailure($publication, $exception, $cooldown);

            return false;
        }

        if ($publication->last_error !== null) {
            $this->logRecovery($publication);
        }

        return true;
    }

    /**
     * @param  (Closure(): bool)|null  $shouldContinue
     */
    private function canContinue(?Closure $shouldContinue): bool
    {
        return ! $this->shouldStop && (! $shouldContinue instanceof Closure || $shouldContinue());
    }

    /**
     * @return array<string, string>
     */
    private function storedHeaders(mixed $headers): array
    {
        if (! is_array($headers)) {
            throw InvalidMessageException::corruptStoredHeaders();
        }

        foreach ($headers as $key => $value) {
            if (! is_string($key) || ! is_string($value)) {
                throw InvalidMessageException::corruptStoredHeaders();
            }
        }

        return $headers;
    }

    private function connection(string $name): Connection
    {
        if (! isset($this->connections[$name])) {
            $this->spoolrail->forgetConnection($name);
            $this->connections[$name] = $this->spoolrail->connection($name);
        }

        return $this->connections[$name];
    }

    private function recordFailure(OutboxPublication $publication, Throwable $exception): void
    {
        try {
            $publication->recordFailure($this->failureSummary($exception));
        } catch (Throwable) {
            // Persisting failure details must not skip reporting or crash sibling lanes.
        }
    }

    private function failureSummary(Throwable $exception): string
    {
        while ($exception->getPrevious() instanceof Throwable) {
            $exception = $exception->getPrevious();
        }

        $message = trim((string) preg_replace('/\s+/u', ' ', mb_scrub($exception->getMessage())));

        return Str::limit($message !== '' ? $message : $exception::class, 500, '');
    }

    private function report(
        OutboxPublication $publication,
        Throwable $failure,
        int $cooldown,
    ): void {
        $this->reporter->reportException(
            "spoolrail:outbox:$publication->id",
            $cooldown,
            OutboxException::publicationFailed(
                outboxId: $publication->id,
                connectionName: $publication->connection,
                topic: $publication->topic,
                previous: $failure,
                messageId: $this->messageId($publication),
            ),
        );
    }

    private function reportDeletionFailure(
        OutboxPublication $publication,
        Throwable $failure,
        int $cooldown,
    ): void {
        $this->reporter->reportException(
            "spoolrail:outbox:delete:$publication->id",
            $cooldown,
            OutboxException::deletionFailed(
                outboxId: $publication->id,
                connectionName: $publication->connection,
                topic: $publication->topic,
                previous: $failure,
                messageId: $this->messageId($publication),
            ),
        );
    }

    private function messageId(OutboxPublication $publication): ?string
    {
        if (! is_array($publication->message)) {
            return null;
        }

        $id = $publication->message['id'] ?? null;

        return is_string($id) && $id !== '' ? $id : null;
    }

    private function exceptionCooldown(): int
    {
        $cooldown = ConfigValue::parseInt(
            $this->config->get('spoolrail.outbox.exception_cooldown', 300),
        );

        if ($cooldown === null || $cooldown < 0) {
            throw ConfigurationException::invalidOutboxExceptionCooldown();
        }

        return $cooldown;
    }

    private function logRecovery(OutboxPublication $publication): void
    {
        try {
            Log::notice('Spoolrail outbox publication recovered.', [
                'outbox_id' => $publication->id,
                'message_id' => $this->messageId($publication),
                'connection' => $publication->connection,
                'topic' => $publication->topic,
            ]);
        } catch (Throwable) {
            // Recovery logging cannot restore a successfully published row.
        }
    }
}
