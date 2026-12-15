<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Support;

use Closure;

/** @internal */
final class HeaderTransformer
{
    /**
     * @var (Closure(array<string, string>): array<string, string>)|null
     */
    private ?Closure $callback = null;

    /**
     * @param  Closure(array<string, string>): array<string, string>  $callback
     */
    public function use(Closure $callback): void
    {
        $this->callback = $callback;
    }

    /**
     * @param  array<string, string>  $headers
     */
    public function transform(array $headers): mixed
    {
        return $this->callback instanceof Closure
            ? ($this->callback)($headers)
            : $headers;
    }
}
