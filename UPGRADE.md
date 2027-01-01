# Upgrade Guide

Apply every version section after your current version, from oldest to newest, up to the version you're installing.

## Unreleased

## v0.12.0

### Outbox messages are stored as text

If you use the outbox, add this migration when you update the package:

```php
Schema::table(config('spoolrail.outbox.table_names.publications'), function (Blueprint $table): void {
    $table->longText('message')->change();
});
```

If you set `SPOOLRAIL_OUTBOX_DATABASE_CONNECTION`, copy the `getConnection()` method from the published `create_outbox_publications_table` migration into this one.

## v0.11.0

### Configuration changes

#### Renamed RabbitMQ `publisher_confirm_timeout`

In a published `config/spoolrail.php`, rename `publisher_confirm_timeout` to `publish_timeout` on every RabbitMQ connection. The old key is ignored without an error.

#### One `exception_cooldown` setting

A top-level `exception_cooldown` in `config/spoolrail.php` replaces `consumer.exception_cooldown` and `outbox.exception_cooldown`. Remove both old keys, which are now ignored without an error. The default is now `60` seconds instead of `300`.

### Behavioral changes and deployment notes

#### `MessageStaged` fires after the transaction commits

`MessageStaged` now fires once the surrounding database transaction commits, and not at all if it rolls back. If a listener saves data that must be part of that transaction, listen to `MessageStaging` instead. It has no `outboxId`, so use `$event->message->id` to identify the message.

#### RabbitMQ queues use a single active consumer by default

New queues now use a single active consumer to keep messages in order during rolling deploys. RabbitMQ can't change this on existing queues, so `spoolrail:ensure-topology` will fail for them. Set `'single_active_consumer' => false` on the existing connection in `config/spoolrail.php` to keep them working as before.

To switch those subscriptions to a single active consumer later, leave that connection unchanged, add a second connection with the setting enabled and [move them to it](https://www.spoolrail.com/subscriptions/#moving-a-subscription) under a new topic name.

#### Google Pub/Sub exactly-once delivery is disabled by default

`exactly_once` now defaults to `false`. Combined with message ordering, it severely limits throughput. If your published `config/spoolrail.php` contains `'exactly_once' => true`, change it to `false`. Then run `php artisan spoolrail:ensure-topology` to update existing subscriptions.

## v0.10.0

### Breaking API changes

#### Renamed queueing events

Three events in `Spoolrail\Spoolrail\Events` were renamed. Their constructor properties are unchanged.

| Before                     | After                   |
| -------------------------- | ----------------------- |
| `MessageConsuming`         | `MessageQueueing`       |
| `MessageConsumed`          | `MessageQueued`         |
| `MessageConsumptionFailed` | `MessageQueueingFailed` |

#### Message payloads must be JSON objects

`Message::make()` now throws `InvalidMessageException` when given a non-empty list. Wrap list payloads under a named key:

```php
// Before
Message::make('orders.synced', [$orderId1, $orderId2]);

// After
Message::make('orders.synced', ['order_ids' => [$orderId1, $orderId2]]);
```

Incoming messages whose payload is not a JSON object are also rejected, so check any external producers publishing to your topics. `InvalidMessageException::payloadMustBeArray()` was renamed to `payloadMustBeObject()`.

Earlier versions sent empty payloads as `[]`, which is now rejected too. If you publish empty payloads, add a field to them and let the outbox and broker drain before upgrading.

#### Direct receipt settlement in `Driver` and `CanBatchSettlement`

This applies only if you implement `Driver` or `CanBatchSettlement` from `Spoolrail\Spoolrail\Contracts`, including in test doubles.

`acknowledge()` and `release()` now receive the receipt (`mixed $receipt`) instead of a `Delivery`. `acknowledgeBatch()` and `releaseBatch()` receive a list of receipts (`array $receipts`), and `acknowledgeBatch()` passes settled receipts to `$settled`.

#### Outbox requires an `outbox_locks` table

If you use the outbox, add this migration before deploying:

```php
Schema::create(config('spoolrail.outbox.table_names.locks', 'outbox_locks'), function (Blueprint $table): void {
    $table->string('name', 64)->primary();
    $table->string('owner', 64)->nullable();
    $table->unsignedBigInteger('expires_at');
});
```

If you set `SPOOLRAIL_OUTBOX_DATABASE_CONNECTION`, copy the `getConnection()` method from the published `create_outbox_publications_table` migration into this one.

If you published `config/spoolrail.php`, add `table_names` under `outbox`:

```php
'table_names' => [
    'publications' => 'outbox_publications',
    'locks' => 'outbox_locks',
],
```

### Behavioral changes and deployment notes

#### `spoolrail:terminate` uses a local file

`spoolrail:terminate` now signals consumers through a file in `storage/framework`. If you deploy to release directories, share `storage` between them.
