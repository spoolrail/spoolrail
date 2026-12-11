<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Support;

/** @internal */
class ConfigValue
{
    public static function parseInt(mixed $value): ?int
    {
        if (is_int($value)) {
            return $value;
        }

        if (! is_string($value)) {
            return null;
        }

        $parsed = filter_var($value, FILTER_VALIDATE_INT);

        if ($parsed === false || (string) $parsed !== $value) {
            return null;
        }

        return $parsed;
    }
}
