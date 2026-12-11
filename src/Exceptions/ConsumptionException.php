<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Exceptions;

use RuntimeException;
use Throwable;

class ConsumptionException extends RuntimeException implements SpoolrailException
{
    public static function consumerStopped(?Throwable $previous = null): self
    {
        return new self(
            'Transport consumption stopped unexpectedly.',
            previous: $previous,
        );
    }

    public static function settlementFailed(Throwable $previous): self
    {
        return new self(
            'The transport could not settle a message after handing it to Laravel Queue.',
            previous: $previous,
        );
    }
}
