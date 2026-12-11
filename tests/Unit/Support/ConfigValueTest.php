<?php

declare(strict_types=1);

use Spoolrail\Spoolrail\Support\ConfigValue;

test('parses integers and canonical base-10 integer strings', function (mixed $input, int $expected): void {
    expect(ConfigValue::parseInt($input))->toBe($expected);
})->with([
    'zero int' => [0, 0],
    'positive int' => [42, 42],
    'negative int' => [-5, -5],
    'zero string' => ['0', 0],
    'positive string' => ['42', 42],
    'negative string' => ['-5', -5],
    'max int string' => [(string) PHP_INT_MAX, PHP_INT_MAX],
    'min int string' => [(string) PHP_INT_MIN, PHP_INT_MIN],
]);

test('rejects non-canonical integer values', function (mixed $input): void {
    expect(ConfigValue::parseInt($input))->toBeNull();
})->with([
    'true' => true,
    'false' => false,
    'whole float' => 5.0,
    'fractional float' => 5.5,
    'plus prefix' => '+5',
    'surrounding spaces' => ' 5 ',
    'negative zero' => '-0',
    'leading zero' => '05',
    'empty string' => '',
    'non-numeric string' => '100ms',
    'overflowing string' => '99999999999999999999999999999',
    'null' => null,
    'array' => [[5]],
]);
