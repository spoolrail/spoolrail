<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Testing\Fakes;

use ArrayObject;
use Carbon\CarbonImmutable;
use Closure;
use Illuminate\Support\Testing\Fakes\Fake;
use PHPUnit\Framework\Assert as PHPUnit;
use Spoolrail\Spoolrail\Message;

/**
 * @phpstan-type RecordedPublication array{
 *     connection: ?string,
 *     topic: string,
 *     type: string,
 *     payload: array<array-key, mixed>,
 *     headers: array<string, string>,
 *     orderingKey: ?string
 * }
 */
class SpoolrailFake implements Fake
{
    /**
     * @var ArrayObject<int, RecordedPublication>
     */
    private ArrayObject $publications;

    private bool $scoped = false;

    private ?string $scopedConnection = null;

    public function __construct()
    {
        $this->publications = new ArrayObject;
    }

    public function connection(?string $name = null): self
    {
        $scoped = clone $this;
        $scoped->scoped = true;
        $scoped->scopedConnection = $this->resolveConnectionName($name);

        return $scoped;
    }

    /**
     * @param  array<string, string>  $headers
     */
    public function publish(
        string $topic,
        Message $message,
        array $headers = [],
        ?string $orderingKey = null,
    ): Message {
        $this->publications->append([
            'connection' => $this->scoped
                ? $this->scopedConnection
                : $this->resolveConnectionName(null),
            'topic' => $topic,
            'type' => $message->type,
            'payload' => $message->payload,
            'headers' => $headers,
            'orderingKey' => $orderingKey,
        ]);

        return $message->withPublishedAt(CarbonImmutable::now('UTC'));
    }

    /**
     * @param  (Closure(array<array-key, mixed>, array<string, string>, ?string, ?string): bool)|int|null  $callback
     */
    public function assertPublished(
        string $topic,
        string $type,
        Closure|int|null $callback = null,
    ): void {
        $onConnection = $this->connectionLabel();

        if (is_int($callback)) {
            $published = $this->matchingPublications($topic, $type);
            $noun = $callback === 1 ? 'message' : 'messages';

            PHPUnit::assertCount(
                $callback,
                $published,
                "Expected $callback [$type] $noun published to [$topic]$onConnection, but found ".count($published).'.',
            );

            return;
        }

        PHPUnit::assertNotEmpty(
            $this->matchingPublications($topic, $type, $callback),
            "The expected [$type] message was not published to [$topic]$onConnection.",
        );
    }

    /**
     * @param  (Closure(array<array-key, mixed>, array<string, string>, ?string, ?string): bool)|int|null  $callback
     */
    public function assertPublishedOn(
        string $connection,
        string $topic,
        string $type,
        Closure|int|null $callback = null,
    ): void {
        $this->connection($connection)->assertPublished($topic, $type, $callback);
    }

    /**
     * @param  (Closure(array<array-key, mixed>, array<string, string>, ?string, ?string): bool)|null  $callback
     */
    public function assertNotPublished(
        string $topic,
        string $type,
        ?Closure $callback = null,
    ): void {
        PHPUnit::assertEmpty(
            $this->matchingPublications($topic, $type, $callback),
            "The unexpected [$type] message was published to [$topic]{$this->connectionLabel()}.",
        );
    }

    /**
     * @param  (Closure(array<array-key, mixed>, array<string, string>, ?string, ?string): bool)|null  $callback
     */
    public function assertNotPublishedOn(
        string $connection,
        string $topic,
        string $type,
        ?Closure $callback = null,
    ): void {
        $this->connection($connection)->assertNotPublished($topic, $type, $callback);
    }

    public function assertNothingPublished(): void
    {
        $publications = $this->scopedPublications();
        $published = implode("\n- ", array_map(
            fn (array $publication): string => $this->formatPublication($publication),
            $publications,
        ));

        PHPUnit::assertEmpty(
            $publications,
            "The following messages were published unexpectedly{$this->connectionLabel()}:\n\n- $published\n",
        );
    }

    public function assertNothingPublishedOn(string $connection): void
    {
        $this->connection($connection)->assertNothingPublished();
    }

    /**
     * @return list<RecordedPublication>
     */
    private function scopedPublications(): array
    {
        $publications = array_values($this->publications->getArrayCopy());

        if (! $this->scoped) {
            return $publications;
        }

        return array_values(array_filter(
            $publications,
            fn (array $publication): bool => $publication['connection'] === $this->scopedConnection,
        ));
    }

    /**
     * @param  (Closure(array<array-key, mixed>, array<string, string>, ?string, ?string): bool)|null  $callback
     * @return list<RecordedPublication>
     */
    private function matchingPublications(
        string $topic,
        string $type,
        ?Closure $callback = null,
    ): array {
        return array_values(array_filter(
            $this->scopedPublications(),
            fn (array $publication): bool => $publication['topic'] === $topic
                && $publication['type'] === $type
                && (! $callback instanceof Closure || $callback(
                    $publication['payload'],
                    $publication['headers'],
                    $publication['orderingKey'],
                    $publication['connection'],
                )),
        ));
    }

    private function resolveConnectionName(?string $name): ?string
    {
        if ($name !== null) {
            return $name;
        }

        $default = config('spoolrail.default');

        return is_string($default) && trim($default) !== '' ? $default : null;
    }

    private function connectionLabel(): string
    {
        if (! $this->scoped) {
            return '';
        }

        return $this->scopedConnection !== null
            ? " on connection [$this->scopedConnection]"
            : ' on the default connection';
    }

    /**
     * @param  RecordedPublication  $publication
     */
    private function formatPublication(array $publication): string
    {
        $connection = ! $this->scoped && $publication['connection'] !== null
            ? " via [{$publication['connection']}]"
            : '';

        return "[{$publication['type']}] on [{$publication['topic']}]$connection";
    }
}
