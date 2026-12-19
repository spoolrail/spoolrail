<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Outbox;

use Illuminate\Database\Eloquent\Model;
use Illuminate\Database\Query\Builder as QueryBuilder;
use Override;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;

/**
 * @property int $id
 * @property string $connection
 * @property string $topic
 * @property string $message
 * @property mixed $headers
 * @property string|null $ordering_key
 * @property string|null $last_error
 * @property int $head_id
 * @property int $backlog_size
 */
class OutboxPublication extends Model
{
    protected $guarded = [];

    #[Override]
    public function getTable(): string
    {
        if (isset($this->table)) {
            return $this->table;
        }

        $table = config('spoolrail.outbox.table_names.publications');

        if (! is_string($table) || trim($table) === '') {
            throw ConfigurationException::invalidOutboxTableName('publications');
        }

        return $table;
    }

    #[Override]
    public function getConnectionName(): ?string
    {
        $connection = parent::getConnectionName();

        if ($connection !== null) {
            return $connection;
        }

        $connection = config('spoolrail.outbox.database_connection');

        if ($connection === null) {
            return null;
        }

        if (! is_string($connection) || trim($connection) === '') {
            throw ConfigurationException::invalidOutboxDatabaseConnection();
        }

        return $connection;
    }

    #[Override]
    protected function newBaseQueryBuilder(): QueryBuilder
    {
        return parent::newBaseQueryBuilder()->useWritePdo();
    }

    /**
     * @return array<string, string>
     */
    #[Override]
    protected function casts(): array
    {
        return [
            // Keep `message` as raw wire JSON because Eloquent's json cast turns {} into PHP [], which hurts interoperability.
            'headers' => 'json',
            'head_id' => 'integer',
            'backlog_size' => 'integer',
        ];
    }

    public static function highestId(): ?int
    {
        return static::query()
            ->orderByDesc('id')
            ->first(['id'])
            ?->id;
    }

    /**
     * @return list<OutboxLane>
     */
    public static function lanesThrough(int $highestPublicationId): array
    {
        $rows = static::query()
            ->selectRaw('MIN(id) AS head_id')
            ->selectRaw('COUNT(*) AS backlog_size')
            ->where('id', '<=', $highestPublicationId)
            ->groupBy('connection', 'topic')
            ->get();

        $lanes = [];

        foreach ($rows as $row) {
            $lanes[] = new OutboxLane(
                headId: $row->head_id,
                backlogSize: $row->backlog_size,
            );
        }

        return $lanes;
    }

    public static function nextHeadInLane(
        string $connectionName,
        string $topic,
        int $highestPublicationId,
    ): ?self {
        return static::query()
            ->select(['id', 'last_error'])
            ->where('connection', $connectionName)
            ->where('topic', $topic)
            ->where('id', '<=', $highestPublicationId)
            ->orderBy('id')
            ->first();
    }

    public function recordFailure(string $summary): void
    {
        $this->forceFill(['last_error' => $summary])->touch();
    }
}
