<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Jobs;

use DateTimeInterface;
use Exception;
use Illuminate\Queue\Attributes\Backoff;
use Illuminate\Queue\Attributes\FailOnTimeout;
use Illuminate\Queue\Attributes\MaxExceptions;
use Illuminate\Queue\Attributes\RetryFor;
use Illuminate\Queue\Attributes\Timeout;
use Illuminate\Queue\Attributes\Tries;
use Illuminate\Support\Carbon;
use ReflectionClass;
use Spoolrail\Spoolrail\Contracts\MessageHandler;
use Throwable;

class HandlerQueuePolicy
{
    private const string TRIES_ATTRIBUTE = Tries::class;

    private const string BACKOFF_ATTRIBUTE = Backoff::class;

    private const string MAX_EXCEPTIONS_ATTRIBUTE = MaxExceptions::class;

    private const string TIMEOUT_ATTRIBUTE = Timeout::class;

    private const string FAIL_ON_TIMEOUT_ATTRIBUTE = FailOnTimeout::class;

    private const string RETRY_FOR_ATTRIBUTE = RetryFor::class;

    /**
     * @param  class-string<MessageHandler>  $handlerClass
     *
     * @throws Throwable
     */
    public function apply(string $handlerClass, HandleMessageJob $job): void
    {
        $handler = new ReflectionClass($handlerClass)->newInstanceWithoutConstructor();

        $job->tries = method_exists($handler, 'tries')
            ? $handler->tries()
            : $this->policyValue($handler, self::TRIES_ATTRIBUTE, 'tries');
        $job->backoff = method_exists($handler, 'backoff')
            ? $handler->backoff()
            : $this->policyValue($handler, self::BACKOFF_ATTRIBUTE, 'backoff');
        $job->maxExceptions = $this->policyValue($handler, self::MAX_EXCEPTIONS_ATTRIBUTE, 'maxExceptions');
        $job->timeout = $this->policyValue($handler, self::TIMEOUT_ATTRIBUTE, 'timeout');
        $job->failOnTimeout = $this->policyValue($handler, self::FAIL_ON_TIMEOUT_ATTRIBUTE, 'failOnTimeout') ?? false;
        $job->retryUntil = $this->resolveRetryUntil($handler);
    }

    /**
     * @param  class-string<MessageHandler>  $handlerClass
     */
    public function retryUntil(string $handlerClass): DateTimeInterface|int|null
    {
        return $this->resolveRetryUntil(
            new ReflectionClass($handlerClass)->newInstanceWithoutConstructor(),
        );
    }

    private function resolveRetryUntil(object $handler): DateTimeInterface|int|null
    {
        if (method_exists($handler, 'retryUntil')) {
            /** @var DateTimeInterface|int|null $retryUntil */
            $retryUntil = $handler->retryUntil();

            return $retryUntil;
        }

        $retryFor = $this->policyValue($handler, self::RETRY_FOR_ATTRIBUTE);

        return is_int($retryFor)
            ? Carbon::now()->addSeconds($retryFor)->getTimestamp()
            : null;
    }

    private function policyValue(object $handler, string $attributeClass, ?string $property = null): mixed
    {
        if (! class_exists($attributeClass)) {
            return $property !== null ? ($handler->{$property} ?? null) : null;
        }

        $reflection = new ReflectionClass($handler);
        $resolvedAttribute = $this->nearestAttribute($reflection, $attributeClass);

        if ($resolvedAttribute === null) {
            return $property !== null ? ($handler->{$property} ?? null) : null;
        }

        [$attribute, $declaringClass] = $resolvedAttribute;

        if (
            $property !== null
            && $this->propertyOverridesInheritedAttribute($handler, $reflection, $property, $declaringClass)
        ) {
            return $handler->{$property};
        }

        return $this->attributeValue($attribute);
    }

    private function attributeValue(object $attribute): mixed
    {
        $values = get_object_vars($attribute);

        return $values === [] ? true : reset($values);
    }

    /**
     * @param  ReflectionClass<object>  $reflection
     * @return array{object, class-string}|null
     */
    private function nearestAttribute(
        ReflectionClass $reflection,
        string $attributeClass,
    ): ?array {
        try {
            do {
                $attributes = $reflection->getAttributes($attributeClass);

                if ($attributes !== []) {
                    return [$attributes[0]->newInstance(), $reflection->getName()];
                }

                foreach ($reflection->getTraits() as $trait) {
                    $attributes = $trait->getAttributes($attributeClass);

                    if ($attributes !== []) {
                        return [$attributes[0]->newInstance(), $reflection->getName()];
                    }
                }
            } while ($reflection = $reflection->getParentClass());
        } catch (Exception) {
            //
        }

        return null;
    }

    /**
     * @param  ReflectionClass<object>  $reflection
     * @param  class-string  $attributeDeclaringClass
     */
    private function propertyOverridesInheritedAttribute(
        object $handler,
        ReflectionClass $reflection,
        string $property,
        string $attributeDeclaringClass,
    ): bool {
        if (! $reflection->hasProperty($property)) {
            return false;
        }

        $reflectionProperty = $reflection->getProperty($property);

        return $reflectionProperty->isPublic()
            && $reflectionProperty->isInitialized($handler)
            && $reflectionProperty->getDeclaringClass()->isSubclassOf($attributeDeclaringClass);
    }
}
