# Changelog

## [Unreleased](https://github.com/spoolrail/spoolrail/compare/v0.12.1...HEAD)

## [v0.12.1](https://github.com/spoolrail/spoolrail/compare/v0.12.0...v0.12.1) - 2026-12-26

### Fixed

- Capture the `spoolrail:terminate` signal before consumer startup preflight so a termination sent during preflight still stops the supervisor https://github.com/spoolrail/spoolrail/pull/87
- Stop orphaned `spoolrail:consume` child processes gracefully when their `spoolrail` supervisor exits unexpectedly, requiring `ext-posix` https://github.com/spoolrail/spoolrail/pull/88

## [v0.12.0](https://github.com/spoolrail/spoolrail/compare/v0.11.1...v0.12.0) - 2026-12-26

### Added

- Support registering multiple `Spoolrail::discardInvalidMessagesWhen()` callbacks, discarding an invalid message as soon as any callback returns `true` instead of overwriting earlier callbacks https://github.com/spoolrail/spoolrail/pull/85

### Changed

- Store outbox messages as `longText` instead of `json` and publish them verbatim so nested empty objects and numeric-keyed objects reach the broker unchanged https://github.com/spoolrail/spoolrail/pull/84
- Reject emoji and disallowed control characters in message header values upfront so headers stay portable https://github.com/spoolrail/spoolrail/pull/86

### Fixed

- Look up AWS SQS queues directly via `GetQueueUrl` instead of `ListQueues` during `spoolrail:ensure-topology` so eventual consistency does not miss existing queues or bypass FIFO/standard conflict checks https://github.com/spoolrail/spoolrail/pull/86

## [v0.11.1](https://github.com/spoolrail/spoolrail/compare/v0.11.0...v0.11.1) - 2026-12-23

### Changed

- Require Laravel 12.10+ for its transaction rollback callbacks https://github.com/spoolrail/spoolrail/pull/83

### Fixed

- Report listener and header callback failures when the surrounding transaction rolls back https://github.com/spoolrail/spoolrail/pull/83
- Stop those failures from interrupting publishing and queue handoff in applications without a database https://github.com/spoolrail/spoolrail/pull/83

## [v0.11.0](https://github.com/spoolrail/spoolrail/compare/v0.10.0...v0.11.0) - 2026-12-23

### Added

- Add `UPGRADE.md` and a bundled `upgrading-spoolrail` Laravel Boost skill https://github.com/spoolrail/spoolrail/pull/73
- Report exceptions thrown by listeners of Spoolrail events through Laravel's exception handler instead of discarding them https://github.com/spoolrail/spoolrail/pull/82

### Changed

- **Breaking:** Create RabbitMQ subscription queues with `x-single-active-consumer` so messages stay in order when consumers overlap, such as during a rolling deploy, controlled by a new `single_active_consumer` connection setting https://github.com/spoolrail/spoolrail/pull/74
- Limit each publication attempt to 10 seconds instead of 60 with a new `publish_timeout` connection setting for RabbitMQ, AWS SNS/SQS, and Google Pub/Sub, replacing `publisher_confirm_timeout` on RabbitMQ https://github.com/spoolrail/spoolrail/pull/78
- Dispatch `MessageStaged` after the surrounding database transaction commits, and not at all when it rolls back https://github.com/spoolrail/spoolrail/pull/79
- Replace `consumer.exception_cooldown` and `outbox.exception_cooldown` with one top-level `exception_cooldown` setting that defaults to 60 seconds instead of 300 https://github.com/spoolrail/spoolrail/pull/82
- Disable Google Pub/Sub `exactly_once` by default, because combining it with message ordering limited delivery to one or two messages per second for each ordering key https://github.com/spoolrail/spoolrail/pull/81
- Increase the default Google Pub/Sub `receive_batch_size` from 10 to 25 https://github.com/spoolrail/spoolrail/pull/81

### Fixed

- Stop delaying messages by about 30 seconds when AWS SNS/SQS and Google Pub/Sub consumers restart by giving open receives up to two seconds to finish and releasing any messages they return https://github.com/spoolrail/spoolrail/pull/80 https://github.com/spoolrail/spoolrail/pull/81
- Prevent one rejected Google Pub/Sub acknowledgment from failing its whole batch when the subscription still enforces exactly-once delivery after `exactly_once` is turned off https://github.com/spoolrail/spoolrail/pull/81
- Report unusable results from the `Spoolrail::transformHeadersUsing()` callback to Laravel's exception handler instead of silently publishing without its headers, and name the offending key in invalid header key errors https://github.com/spoolrail/spoolrail/pull/77
- Recommend keeping the setting or recreating the subscription when `spoolrail:ensure-topology` reports a Google Pub/Sub `message_ordering` mismatch, instead of running a replacement subscription alongside it https://github.com/spoolrail/spoolrail/pull/75

## [v0.10.0](https://github.com/spoolrail/spoolrail/compare/v0.9.0...v0.10.0) - 2026-12-20

### Added

- Support inline JSON and base64-encoded service-account credentials in `SPOOLRAIL_GOOGLE_CREDENTIALS` alongside file paths, validate service-account email and RSA private key format during setup, and classify pre-send authentication failures as not sent https://github.com/spoolrail/spoolrail/pull/56
- **Breaking:** Coordinate concurrent `spoolrail:publish` runs with a self-renewing database lease in a new `outbox_locks` table, enforce a 10-second bounded shutdown timeout for outbox workers, and stop retrying publications on shutdown signals https://github.com/spoolrail/spoolrail/pull/57
- Make outbox table names configurable via `spoolrail.outbox.table_names` (`publications` and `locks`) https://github.com/spoolrail/spoolrail/pull/63
- Bind `spoolrail.consumer.processes` to the `SPOOLRAIL_CONSUMER_PROCESSES` environment variable

### Changed

- **Breaking:** Rename `MessageConsuming`, `MessageConsumed`, and `MessageConsumptionFailed` events to `MessageQueueing`, `MessageQueued`, and `MessageQueueingFailed` https://github.com/spoolrail/spoolrail/pull/72
- **Breaking:** Require message payloads to be JSON objects, serializing empty PHP arrays as `{}` and rejecting non-empty list payloads in `Message::make()` and non-object top-level payloads on decode https://github.com/spoolrail/spoolrail/pull/71
- **Breaking:** Settle native broker receipts directly in `Driver` and `CanBatchSettlement` after queue handoff instead of retaining message payloads and headers in memory https://github.com/spoolrail/spoolrail/pull/68
- Move the host-scoped `spoolrail:terminate` signal from Laravel's default cache to a local file in `storage/framework`, eliminating per-second cache polling and the `cache.default` startup requirement https://github.com/spoolrail/spoolrail/pull/58
- Default `spoolrail.outbox.database_connection` to `null` and let Laravel's migrator control the active `Schema` connection so `database.default`, `migrate --database`, and `migrate --pretend` work as expected https://github.com/spoolrail/spoolrail/pull/61
- Run consumer startup preflight in a short-lived subprocess and resolve the rate limiter and in-process consumer lazily so unused SDKs and connections stay out of the long-lived supervisor process https://github.com/spoolrail/spoolrail/pull/67
- Emit UTC microsecond timestamps for `published_at` in message envelopes and truncate incoming timestamps with more than 6 fractional digits to microseconds instead of rejecting them https://github.com/spoolrail/spoolrail/pull/70
- Send `MessageSystemAttributeNames` instead of the deprecated `AttributeNames` parameter in AWS SQS receive requests

### Fixed

- Recycle idle RabbitMQ publisher connections at the heartbeat interval instead of twice the heartbeat interval and close open connections when a Laravel Octane worker stops https://github.com/spoolrail/spoolrail/pull/59
- Initialize `SpoolrailManager` on Laravel Octane worker start so requests reuse broker connections and release connections immediately when a manager is discarded https://github.com/spoolrail/spoolrail/pull/60
- Check the clock after outbox lease renewals and cap worker shutdown waits to the remaining lease time so workers cannot publish past lease expiry or takeover https://github.com/spoolrail/spoolrail/pull/62
- Reject blank `--connection` values on `php artisan spoolrail` cleanly, keep JSON array deliveries retryable with an object-envelope error, and close `CanClose` drivers once when consumer execution unwinds on error https://github.com/spoolrail/spoolrail/pull/64
- Point the `Spoolrail` facade at `SpoolrailManager::class` and subclass the manager and connection in `Spoolrail::fake()` so dependency-injected `SpoolrailManager` instances and manager methods work while faked https://github.com/spoolrail/spoolrail/pull/66
- Close RabbitMQ sockets and channels on missed heartbeats and drain Guzzle's promise task queue when cancelling pending AWS and Google Pub/Sub consumer operations https://github.com/spoolrail/spoolrail/pull/69

## [v0.9.0](https://github.com/spoolrail/spoolrail/compare/v0.8.0...v0.9.0) - 2026-12-14

### Added

- Support Laravel 13's `#[RetryFor]` attribute when resolving message handler retry deadlines during queue handoff and `queue:retry` https://github.com/spoolrail/spoolrail/pull/49

### Changed

- **Breaking:** Simplify error handling and consolidate the exception hierarchy to 8 classes rooted at `SpoolrailException`, make subscription deletion idempotent across RabbitMQ, AWS, and Google Pub/Sub, isolate outbox lane failures, and support `exception_cooldown: 0` https://github.com/spoolrail/spoolrail/pull/33
- **Breaking:** Delimit subscription ownership prefixes with `--` instead of `-` across RabbitMQ, AWS, and Google Pub/Sub so shorter prefixes cannot match longer ones https://github.com/spoolrail/spoolrail/pull/34
- Use separate lazy AMQP connections for RabbitMQ publishing and consuming so publish failures and flow control stay isolated from consumer settlement https://github.com/spoolrail/spoolrail/pull/38
- Isolate RabbitMQ consumer channels per subscription so missing queues only affect their lane and released messages requeue in order https://github.com/spoolrail/spoolrail/pull/45
- Allow `spoolrail:prune-subscriptions` to run on connections with no declared subscriptions while continuing to protect active same-driver sibling subscriptions https://github.com/spoolrail/spoolrail/pull/46
- Validate `SPOOLRAIL_PREFIX` during consumer preflight for topology-managed connections so invalid configuration fails immediately before spawning workers https://github.com/spoolrail/spoolrail/pull/47

### Removed

- **Breaking:** Remove the `ConsumptionFailure` enum https://github.com/spoolrail/spoolrail/pull/32

### Fixed

- Configure RabbitMQ channel RPC and socket timeouts from `connection_timeout` so closing stalled connections cannot block indefinitely https://github.com/spoolrail/spoolrail/pull/35
- Re-evaluate handler `retryUntil()` deadlines when retrying failed `HandleMessageJob` jobs via `queue:retry` https://github.com/spoolrail/spoolrail/pull/36
- Back off the Guzzle consumer reactor during delayed transfers such as AWS SDK retries to prevent 100% CPU spin loops https://github.com/spoolrail/spoolrail/pull/37
- Resolve AWS default credentials synchronously in consumers to prevent deadlocks when temporary credentials refresh https://github.com/spoolrail/spoolrail/pull/39
- Resolve uncached AWS SQS queue URLs asynchronously in consumers so slow lookups do not block sibling subscriptions or graceful shutdown https://github.com/spoolrail/spoolrail/pull/40
- Detect and reject BigQuery export subscriptions during Google Pub/Sub topology checks https://github.com/spoolrail/spoolrail/pull/41
- Verify the active AWS identity matches the configured owning account before listing or pruning SQS queues https://github.com/spoolrail/spoolrail/pull/42
- Protect declared subscriptions on sibling connections sharing the same driver when running `spoolrail:prune-subscriptions` https://github.com/spoolrail/spoolrail/pull/43
- Configure default OAuth scopes for Google Pub/Sub Application Default Credentials https://github.com/spoolrail/spoolrail/pull/44
- Route outbox dispatcher reads to the primary write database connection to avoid duplicate or out-of-order publishing under read-replica lag https://github.com/spoolrail/spoolrail/pull/48
- Bound Google Pub/Sub HTTP connect timeouts with a configurable `connection_timeout` (defaulting to 3 seconds) and evaluate consumer recovery stability only when receives complete https://github.com/spoolrail/spoolrail/pull/50
- Read RabbitMQ virtual host default queue types from the virtual host list so topology sync works without cluster-wide administrator credentials https://github.com/spoolrail/spoolrail/pull/52
