# Spoolrail

[![Tests](https://github.com/spoolrail/spoolrail/actions/workflows/tests.yml/badge.svg)](https://github.com/spoolrail/spoolrail/actions/workflows/tests.yml)
[![Latest Version on Packagist](https://img.shields.io/packagist/v/spoolrail/spoolrail.svg)](https://packagist.org/packages/spoolrail/spoolrail)

Message broker library made native to Laravel for building resilient distributed systems.

See **[spoolrail.com](https://www.spoolrail.com)** for the full documentation.

## Supported Drivers

- 🐇 RabbitMQ
- 📦 AWS SNS/SQS
- ☁️ Google Pub/Sub

## Why Spoolrail

- **Laravel Queue execution:** Delivered messages go straight to Laravel Queue, so you keep your existing workers, Horizon, retries, backoff, timeouts, middleware, and failure handling instead of managing a separate job system.
- **Safe delivery defaults:** Messages are delivered once and in order by default across every supported driver, with explicit opt-outs when you want to trade those [guarantees](https://www.spoolrail.com/delivery-guarantees/) for higher throughput.
- **Built-in transactional outbox:** Commit database changes and message publications atomically using the same [`Spoolrail::publish()`](https://www.spoolrail.com/outbox/) API, with per-topic ordered publishing.
- **Managed broker topology:** Declare [subscriptions](https://www.spoolrail.com/subscriptions/) in `routes/subscriptions.php` and let Spoolrail create and sync broker resources during deploys instead of configuring them manually.
- **One portable API:** Switch between [RabbitMQ](https://www.spoolrail.com/rabbitmq/), [AWS SNS/SQS](https://www.spoolrail.com/snssqs/), and [Google Pub/Sub](https://www.spoolrail.com/pubsub/) without rewriting publishers or handlers.

## Example

Publish a message:

```php
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\Message;

Spoolrail::publish(
    'orders',
    Message::make('order.created', ['order_id' => $order->id]),
);
```

With the transactional outbox enabled (`SPOOLRAIL_OUTBOX=true`), the same call commits atomically with your database changes:

```php
DB::transaction(function () use ($order) {
    $order->save();

    Spoolrail::publish(
        'orders',
        Message::make('order.created', ['order_id' => $order->id]),
    );
});
```

Declare a subscription in `routes/subscriptions.php`:

```php
use App\Messages\ReserveInventoryHandler;
use Spoolrail\Spoolrail\Facades\Spoolrail;

Spoolrail::subscribe(
    topic: 'orders',
    name: 'warehouse-orders',
    // Runs on your Laravel queue. Supports native job config
    // like tries, backoff, timeout, middleware, attributes, failed(), and so on.
    handler: ReserveInventoryHandler::class,
)->onQueue('inventory');
```

Sync broker resources on deploy and run the consumer:

```bash
php artisan spoolrail:ensure-topology
php artisan spoolrail
```

## Why a Message Broker?

A message broker lets different apps communicate without being directly connected. One app sends a message, the broker holds it, and another app picks it up later. Think of it like leaving a note for your coworker instead of waiting around to tell them in person.

This prevents the brittleness of direct HTTP calls, where one app has to wait for the other. So, whether the receiving app is offline or the system is overwhelmed by a sudden spike in traffic, messages wait safely in a queue until the system is ready to process them.

Message brokers are common in microservices and service-oriented architectures to handle async communication and keep things loosely coupled.

## Package Goals

Message broker systems are powerful, but that power can lead to complexity. There are no plans to chase every feature or configuration knob across drivers with this package. The goal is to focus on what’s essential for every broker implementation, delivering an elegant, driver-agnostic, and delightful API, even if that means leaving some bells and whistles behind.

## Credits

Created by [Alexander Diachenko](https://github.com/adiachenko) and a handful of polite robots who had to be told "no, simpler" a few hundred times.
