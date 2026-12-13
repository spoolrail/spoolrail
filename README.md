# Spoolrail

[![Tests](https://github.com/spoolrail/spoolrail/actions/workflows/tests.yml/badge.svg)](https://github.com/spoolrail/spoolrail/actions/workflows/tests.yml)
[![Latest Version on Packagist](https://img.shields.io/packagist/v/spoolrail/spoolrail.svg)](https://packagist.org/packages/spoolrail/spoolrail)

Message broker library made native to Laravel for building resilient distributed systems.

## Documentation

You can find the full documentation at **[spoolrail.com](https://www.spoolrail.com)**.

## Supported Drivers

- 🐇 RabbitMQ
- 📦 AWS SNS/SQS
- ☁️ Google Pub/Sub

## Why Spoolrail

- **One portable API:** Switch between brokers without rewriting publishers or handlers.
- **Runs on Laravel queues:** Delivered messages go straight to Laravel queues, so you keep your existing workers, Horizon, retries, backoff, timeouts, middleware, and failure handling instead of managing a separate job system.
- **Safe delivery defaults:** Messages are delivered once and in order by default across every supported driver, with explicit opt-outs when you want to trade those guarantees for higher throughput.
- **Built-in transactional outbox:** Commit database changes and message publications atomically using the same `Spoolrail::publish()` API, with per-topic ordered publishing.
- **Managed broker topology:** Declare subscriptions in `routes/subscriptions.php` and let Spoolrail create and sync broker resources during deploys instead of configuring them manually.
- **Built to scale:** Sustain [thousands of messages a second](https://www.spoolrail.com/#built-to-scale) per process, and scale horizontally so PHP never becomes your bottleneck.

## Usage

Publish a message:

```php
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\Message;

Spoolrail::publish(
    'orders',
    Message::make('order.created', ['order_id' => $order->id]),
);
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

Sync broker resources on deploy:

```bash
php artisan spoolrail:ensure-topology
```

Run the consumer:

```bash
php artisan spoolrail
```

See the **[full documentation](https://www.spoolrail.com)** to get started.

## Why a Message Broker?

A message broker lets different apps communicate without being directly connected. One app sends a message, the broker holds it, and another app picks it up later. Think of it like leaving a note for your coworker instead of waiting around to tell them in person.

This prevents the brittleness of direct HTTP calls, where one app has to wait for the other. So, whether the receiving app is offline or the system is overwhelmed by a sudden spike in traffic, messages wait safely in a queue until the system is ready to process them.

Message brokers are common in microservices and service-oriented architectures to handle async communication and keep things loosely coupled.

## Package Goals

Message broker systems are powerful, but that power can lead to complexity. There are no plans to chase every feature or configuration knob across drivers with this package. The goal is to focus on what’s essential for every broker implementation, delivering an elegant, driver-agnostic, and delightful API, even if that means leaving some bells and whistles behind.

## Credits

Created by [Alexander Diachenko](https://github.com/adiachenko) and a handful of robots who had to be told "no, simpler" a few dozen times.
