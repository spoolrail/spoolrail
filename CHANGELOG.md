# Changelog

## [Unreleased](https://github.com/spoolrail/spoolrail/compare/v0.9.0...HEAD)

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
