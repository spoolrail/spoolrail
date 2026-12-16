<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Testing\Fakes;

use ArrayObject;
use Closure;
use Illuminate\Contracts\Config\Repository;
use Illuminate\Contracts\Foundation\Application;
use Illuminate\Support\Testing\Fakes\Fake;
use Override;
use PHPUnit\Framework\Assert as PHPUnit;
use Spoolrail\Spoolrail\Connection;
use Spoolrail\Spoolrail\MessageEnvelope;
use Spoolrail\Spoolrail\SpoolrailManager;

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
class SpoolrailFake extends SpoolrailManager implements Fake
{
    /**
     * @var ArrayObject<int, RecordedPublication>
     */
    private ArrayObject $publications;

    public function __construct(
        Application $app,
        private Repository $fakeConfig,
        private MessageEnvelope $fakeEnvelope,
    ) {
        parent::__construct($app, $fakeConfig, $fakeEnvelope);

        $this->publications = new ArrayObject;
    }

    #[Override]
    public function connection(?string $name = null): Connection
    {
        return new FakeConnection(
            $this->publications,
            $this->resolveConnectionName($name),
            $this->fakeEnvelope,
        );
    }

    #[Override]
    public function forgetConnection(?string $name = null): void {}

    /**
     * @param  (Closure(array<array-key, mixed>, array<string, string>, ?string, ?string): bool)|int|null  $callback
     */
    public function assertPublished(
        string $topic,
        string $type,
        Closure|int|null $callback = null,
    ): void {
        $this->assertPublishedFor(null, $topic, $type, $callback);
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
        $this->assertPublishedFor($connection, $topic, $type, $callback);
    }

    /**
     * @param  (Closure(array<array-key, mixed>, array<string, string>, ?string, ?string): bool)|null  $callback
     */
    public function assertNotPublished(
        string $topic,
        string $type,
        ?Closure $callback = null,
    ): void {
        $this->assertNotPublishedFor(null, $topic, $type, $callback);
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
        $this->assertNotPublishedFor($connection, $topic, $type, $callback);
    }

    public function assertNothingPublished(): void
    {
        $this->assertNothingPublishedFor(null);
    }

    public function assertNothingPublishedOn(string $connection): void
    {
        $this->assertNothingPublishedFor($connection);
    }

    /**
     * @param  (Closure(array<array-key, mixed>, array<string, string>, ?string, ?string): bool)|int|null  $callback
     */
    private function assertPublishedFor(
        ?string $connection,
        string $topic,
        string $type,
        Closure|int|null $callback,
    ): void {
        $onConnection = $this->connectionLabel($connection);

        if (is_int($callback)) {
            $published = $this->matchingPublications($connection, $topic, $type);
            $noun = $callback === 1 ? 'message' : 'messages';

            PHPUnit::assertCount(
                $callback,
                $published,
                "Expected $callback [$type] $noun published to [$topic]$onConnection, but found ".count($published).'.',
            );

            return;
        }

        PHPUnit::assertNotEmpty(
            $this->matchingPublications($connection, $topic, $type, $callback),
            "The expected [$type] message was not published to [$topic]$onConnection.",
        );
    }

    /**
     * @param  (Closure(array<array-key, mixed>, array<string, string>, ?string, ?string): bool)|null  $callback
     */
    private function assertNotPublishedFor(
        ?string $connection,
        string $topic,
        string $type,
        ?Closure $callback,
    ): void {
        PHPUnit::assertEmpty(
            $this->matchingPublications($connection, $topic, $type, $callback),
            "The unexpected [$type] message was published to [$topic]{$this->connectionLabel($connection)}.",
        );
    }

    private function assertNothingPublishedFor(?string $connection): void
    {
        $publications = $this->scopedPublications($connection);
        $published = implode("\n- ", array_map(
            fn (array $publication): string => $this->formatPublication($publication, $connection),
            $publications,
        ));

        PHPUnit::assertEmpty(
            $publications,
            "The following messages were published unexpectedly{$this->connectionLabel($connection)}:\n\n- $published\n",
        );
    }

    /**
     * @return list<RecordedPublication>
     */
    private function scopedPublications(?string $connection): array
    {
        $publications = array_values($this->publications->getArrayCopy());

        if ($connection === null) {
            return $publications;
        }

        return array_values(array_filter(
            $publications,
            static fn (array $publication): bool => $publication['connection'] === $connection,
        ));
    }

    /**
     * @param  (Closure(array<array-key, mixed>, array<string, string>, ?string, ?string): bool)|null  $callback
     * @return list<RecordedPublication>
     */
    private function matchingPublications(
        ?string $connection,
        string $topic,
        string $type,
        ?Closure $callback = null,
    ): array {
        return array_values(array_filter(
            $this->scopedPublications($connection),
            static fn (array $publication): bool => $publication['topic'] === $topic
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

        $default = $this->fakeConfig->get('spoolrail.default');

        return is_string($default) && trim($default) !== '' ? $default : null;
    }

    private function connectionLabel(?string $connection): string
    {
        return $connection !== null ? " on connection [$connection]" : '';
    }

    /**
     * @param  RecordedPublication  $publication
     */
    private function formatPublication(array $publication, ?string $connection): string
    {
        $via = $connection === null && $publication['connection'] !== null
            ? " via [{$publication['connection']}]"
            : '';

        return "[{$publication['type']}] on [{$publication['topic']}]$via";
    }
}
