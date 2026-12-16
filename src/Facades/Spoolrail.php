<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Facades;

use Closure;
use Illuminate\Contracts\Config\Repository;
use Illuminate\Contracts\Container\BindingResolutionException;
use Illuminate\Contracts\Foundation\Application;
use Illuminate\Support\Facades\Facade;
use Override;
use ReflectionException;
use Spoolrail\Spoolrail\Connection;
use Spoolrail\Spoolrail\Contracts\MessageHandler;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Message;
use Spoolrail\Spoolrail\MessageEnvelope;
use Spoolrail\Spoolrail\SpoolrailManager;
use Spoolrail\Spoolrail\Subscriptions\Subscription;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionRegistry;
use Spoolrail\Spoolrail\Testing\Fakes\SpoolrailFake;

/**
 * @method static Connection connection(?string $name = null)
 * @method static SpoolrailManager extend(string $driver, Closure $creator)
 * @method static void forgetConnection(?string $name = null)
 * @method static Message publish(string $topic, Message $message, array<string, string> $headers = [], ?string $orderingKey = null)
 * @method static void transformHeadersUsing(Closure $callback)
 * @method static void discardInvalidMessagesWhen(Closure $callback)
 * @method static void assertNothingPublished()
 * @method static void assertNothingPublishedOn(string $connection)
 * @method static void assertNotPublished(string $topic, string $type, ?Closure $callback = null)
 * @method static void assertNotPublishedOn(string $connection, string $topic, string $type, ?Closure $callback = null)
 * @method static void assertPublished(string $topic, string $type, Closure|int|null $callback = null)
 * @method static void assertPublishedOn(string $connection, string $topic, string $type, Closure|int|null $callback = null)
 *
 * @see SpoolrailManager
 * @see SpoolrailFake
 */
class Spoolrail extends Facade
{
    public static function fake(): SpoolrailFake
    {
        /** @var Application $app */
        $app = static::getFacadeApplication();

        $fake = new SpoolrailFake(
            $app,
            $app->make(Repository::class),
            $app->make(MessageEnvelope::class),
        );

        static::swap($fake);

        return $fake;
    }

    /**
     * @param  class-string<MessageHandler>  $handler
     *
     * @throws BindingResolutionException
     * @throws ConfigurationException
     * @throws ReflectionException
     */
    public static function subscribe(string $topic, string $name, string $handler): Subscription
    {
        /** @var Application $app */
        $app = static::getFacadeApplication();

        return $app
            ->make(SubscriptionRegistry::class)
            ->subscribe($topic, $name, $handler);
    }

    #[Override]
    protected static function getFacadeAccessor(): string
    {
        return SpoolrailManager::class;
    }
}
