# Upgrade Guide

This guide records breaking API changes, behavioral shifts, and deployment migrations between releases of `spoolrail/spoolrail`.

When upgrading across multiple versions, apply every version section strictly newer than your starting version up through your target version in order from oldest to newest.

## Unreleased

## v0.12.0

### Behavioral changes and deployment notes

#### Outbox messages are stored as text

If you use the outbox, add this migration when you update the package:

```php
Schema::table('outbox_publications', function (Blueprint $table): void {
    $table->longText('message')->change();
});
```

## v0.11.0

### Configuration changes

#### Renamed RabbitMQ `publisher_confirm_timeout`

In a published `config/spoolrail.php`, rename `publisher_confirm_timeout` to `publish_timeout` on every RabbitMQ connection. The old key is ignored without an error.

#### One `exception_cooldown` setting

A top-level `exception_cooldown` in `config/spoolrail.php` replaces `consumer.exception_cooldown` and `outbox.exception_cooldown`. Remove both old keys, which are now ignored without an error. The default is now `60` seconds instead of `300`.

### Behavioral changes and deployment notes

#### Publication attempts time out after 10 seconds

Each publication attempt now waits up to 10 seconds for the broker instead of 60. To allow more time, set `publish_timeout` on the connection. On AWS, `request_timeout` no longer applies to publishing.

#### `MessageStaged` fires after the transaction commits

`MessageStaged` now fires once the surrounding database transaction commits, and not at all if it rolls back. If a listener saves data that must be part of that transaction, listen to `MessageStaging` instead. It has no `outboxId`, so use `$event->message->id` to identify the message.

**What to search for:** `MessageStaged` across `app/` and `tests/`.

#### RabbitMQ queues use a single active consumer by default

New RabbitMQ queues are declared with `x-single-active-consumer`, so messages stay in order when old and new consumers overlap during a rolling deploy. RabbitMQ cannot add this argument to an existing queue, so `spoolrail:ensure-topology` fails for queues created by earlier versions until you choose one of these options:

- **Keep the queues.** Set `'single_active_consumer' => false` on the RabbitMQ connection in `config/spoolrail.php`. Behavior stays the same as before.
- **Recreate the queues.** Pause publishers, let consumers drain the queues, then stop the consumers and delete the queues. Run `spoolrail:ensure-topology` and start the consumers before resuming publishers, because RabbitMQ drops messages published while a queue is missing.

#### Google Pub/Sub exactly-once delivery is disabled by default

Spoolrail still skips duplicates itself. `exactly_once` now defaults to `false`, because combining it with message ordering limited delivery to one or two messages per second for each ordering key. If your published `config/spoolrail.php` contains `'exactly_once' => true`, change it to `false`. Then run `php artisan spoolrail:ensure-topology` to update existing subscriptions.

## v0.10.0

### Breaking API changes

#### Renamed queueing events

The three consumer handoff events in `Spoolrail\Spoolrail\Events` were renamed to reflect queue handoff rather than handler execution. Their constructor properties are unchanged.

| Before                                                | After                                              |
| ----------------------------------------------------- | -------------------------------------------------- |
| `Spoolrail\Spoolrail\Events\MessageConsuming`         | `Spoolrail\Spoolrail\Events\MessageQueueing`       |
| `Spoolrail\Spoolrail\Events\MessageConsumed`          | `Spoolrail\Spoolrail\Events\MessageQueued`         |
| `Spoolrail\Spoolrail\Events\MessageConsumptionFailed` | `Spoolrail\Spoolrail\Events\MessageQueueingFailed` |

**What to search for:** `MessageConsuming`, `MessageConsumed`, and `MessageConsumptionFailed` across `app/` and `tests/`.

#### Message payloads must be JSON objects

`Message::make()` now throws `InvalidMessageException` when given a non-empty list array (where `array_is_list($payload)` is true). Empty PHP arrays (`[]`) remain valid and serialize as `{}`. Incoming envelopes whose top-level payload is not a JSON object are also rejected, and `InvalidMessageException::payloadMustBeArray()` was renamed to `InvalidMessageException::payloadMustBeObject()`.

Wrap list payloads under a named key:

```php
// Before
Message::make('orders.synced', [$orderId1, $orderId2]);

// After
Message::make('orders.synced', ['order_ids' => [$orderId1, $orderId2]]);
```

**What to search for:** `Message::make(` and `payloadMustBeArray` across `app/` and `tests/`.

Static analysis may not catch dynamic list arrays passed at runtime. Also check external producers publishing to your topics so they send JSON object payloads rather than JSON arrays.

#### Direct receipt settlement in `Driver` and `CanBatchSettlement`

Custom drivers and test doubles implementing `Spoolrail\Spoolrail\Contracts\Driver` or `Spoolrail\Spoolrail\Contracts\CanBatchSettlement` now settle native broker receipts directly instead of `Delivery` wrappers. Applications using only the built-in drivers can skip this item.

| Method                                 | Before                                                                                                     | After                                                                                |
| -------------------------------------- | ---------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| `Driver::acknowledge`                  | `Delivery $delivery`                                                                                       | `mixed $receipt`                                                                     |
| `Driver::release`                      | `Delivery $delivery`                                                                                       | `mixed $receipt`                                                                     |
| `CanBatchSettlement::acknowledgeBatch` | `array $deliveries` (`non-empty-list<Delivery<TReceipt>>`), `$settled` receives `list<Delivery<TReceipt>>` | `array $receipts` (`non-empty-list<TReceipt>`), `$settled` receives `list<TReceipt>` |
| `CanBatchSettlement::releaseBatch`     | `array $deliveries` (`non-empty-list<Delivery<TReceipt>>`)                                                 | `array $receipts` (`non-empty-list<TReceipt>`)                                       |

**What to search for:** `implements Driver`, `implements CanBatchSettlement`, `acknowledgeBatch(`, and `releaseBatch(` across `app/` and `tests/`.

#### Outbox database lease requires an `outbox_locks` table

If your application uses the transactional outbox, concurrent `spoolrail:publish` runs now coordinate through a database lease stored in `outbox_locks`. Applications that already ran the initial outbox migration must add a new migration creating this table before deploying `v0.10.0`:

```php
Schema::create(config('spoolrail.outbox.table_names.locks', 'outbox_locks'), function (Blueprint $table): void {
    $table->string('name', 64)->primary();
    $table->string('owner', 64)->nullable();
    $table->unsignedBigInteger('expires_at');
});
```

If you published `config/spoolrail.php`, add `table_names` under `outbox`:

```php
'table_names' => [
    'publications' => 'outbox_publications',
    'locks' => 'outbox_locks',
],
```

**What to search for:** `SPOOLRAIL_OUTBOX`, `outbox_publications`, and `config/spoolrail.php` across `config/`, `database/migrations/`, and `.env*`.

### Behavioral changes and deployment notes

- **File-based `spoolrail:terminate` signal.** The termination signal moved from Laravel's default cache to a local file in `storage/framework`. Consumers no longer require a configured cache store at startup, and `spoolrail:terminate` must run on the same host with access to the same writable `storage/framework` directory as the consumer supervisor.
- **Outbox `database_connection` defaults to `null`.** If you published `config/spoolrail.php`, update `outbox.database_connection` to `env('SPOOLRAIL_OUTBOX_DATABASE_CONNECTION')` (defaulting to `null`) so Laravel's active database connection, `migrate --database`, and `migrate --pretend` behave as expected.
- **Microsecond `published_at` timestamps.** Outgoing message envelopes now emit UTC timestamps with microsecond precision. Check tests or downstream consumers that assert exact second-precision timestamp strings.
