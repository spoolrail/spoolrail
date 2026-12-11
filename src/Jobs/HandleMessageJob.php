<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Jobs;

use DateTimeInterface;
use Illuminate\Container\Container;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Queue\InteractsWithQueue;
use ReflectionClass;
use Spoolrail\Spoolrail\Contracts\MessageHandler;
use Spoolrail\Spoolrail\Message;
use Spoolrail\Spoolrail\Subscriptions\SubscriptionRegistry;
use Spoolrail\Spoolrail\TransportContext;
use Throwable;

class HandleMessageJob
{
    use InteractsWithQueue;

    public bool $afterCommit = false;

    public mixed $tries = null;

    public mixed $backoff = null;

    public mixed $maxExceptions = null;

    public mixed $timeout = null;

    public mixed $failOnTimeout = false;

    public mixed $retryUntil = null;

    // Non-null values preserve middleware captured by already queued jobs.
    public mixed $middleware = null;

    public function __construct(
        public readonly Message $message,
    ) {}

    public function displayName(): string
    {
        return $this->resolveHandlerClass() ?? self::class;
    }

    public function retryUntil(): DateTimeInterface|int|null
    {
        $handlerClass = $this->resolveHandlerClass();

        if ($handlerClass === null || ! method_exists($handlerClass, 'retryUntil')) {
            return null;
        }

        $handler = new ReflectionClass($handlerClass)->newInstanceWithoutConstructor();

        if (! method_exists($handler, 'retryUntil')) {
            return null;
        }

        /** @var DateTimeInterface|int|null $retryUntil */
        $retryUntil = $handler->retryUntil();

        return $retryUntil;
    }

    /**
     * @return list<string>
     */
    public function tags(): array
    {
        $transport = $this->transport();
        $tags = [
            "spoolrail:subscription:$transport->subscription",
            "spoolrail:topic:$transport->topic",
            "spoolrail:type:{$this->message->type}",
        ];
        $handlerClass = $this->resolveHandlerClass();

        if ($handlerClass === null) {
            return $tags;
        }

        return $this->mergeHandlerTags($handlerClass, $tags);
    }

    public function middleware(): mixed
    {
        if ($this->middleware !== null) {
            return [];
        }

        $handlerClass = Container::getInstance()->get(SubscriptionRegistry::class)
            ->resolveForQueuedMessage($this->transport()->subscription)
            ->handlerClass();

        $handler = new ReflectionClass($handlerClass)->newInstanceWithoutConstructor();

        return method_exists($handler, 'middleware') ? $handler->middleware($this->message) : [];
    }

    public function handle(SubscriptionRegistry $subscriptions, Container $container): void
    {
        $subscription = $subscriptions->resolveForQueuedMessage($this->transport()->subscription);
        $handler = $container->get($subscription->handlerClass());

        $handler->handle($this->message);
    }

    public function failed(?Throwable $exception): void
    {
        $handlerClass = $this->resolveHandlerClass();

        if ($handlerClass === null || ! method_exists($handlerClass, 'failed')) {
            return;
        }

        $handler = Container::getInstance()->get($handlerClass);

        if (! method_exists($handler, 'failed')) {
            return;
        }

        $handler->failed($this->message, $exception);
    }

    /**
     * @param  class-string<MessageHandler>  $handlerClass
     * @param  list<string>  $defaultTags
     * @return list<string>
     */
    private function mergeHandlerTags(string $handlerClass, array $defaultTags): array
    {
        try {
            $handler = new ReflectionClass($handlerClass)->newInstanceWithoutConstructor();

            if (! method_exists($handler, 'tags')) {
                return $defaultTags;
            }

            /** @var array<array-key, string> $handlerTags */
            $handlerTags = $handler->tags($this->message);

            return array_values(array_unique([...$defaultTags, ...$handlerTags]));
        } catch (Throwable $exception) {
            $this->report($exception);

            return $defaultTags;
        }
    }

    private function report(Throwable $exception): void
    {
        try {
            $container = Container::getInstance();

            if ($container->bound(ExceptionHandler::class)) {
                $container->make(ExceptionHandler::class)->report($exception);
            }
        } catch (Throwable) {
            // Tag failures must not interrupt queue handoff or job observation.
        }
    }

    /**
     * @return class-string<MessageHandler>|null
     */
    private function resolveHandlerClass(): ?string
    {
        return Container::getInstance()
            ->get(SubscriptionRegistry::class)
            ->findForQueuedMessage($this->transport()->subscription)
            ?->handlerClass();
    }

    private function transport(): TransportContext
    {
        /** @var TransportContext $transport */
        $transport = $this->message->transport;

        return $transport;
    }
}
