<?php

declare(strict_types=1);

use Illuminate\Http\Client\Factory;
use Illuminate\Http\Client\Request;
use Spoolrail\Spoolrail\Exceptions\ConfigurationException;
use Spoolrail\Spoolrail\Exceptions\TopologyException;
use Spoolrail\Spoolrail\RabbitMq\ConnectionConfig;
use Spoolrail\Spoolrail\RabbitMq\ManagementClient;

test('maps the management HTTPS endpoint identity and private CA into a verified HTTP request', function (): void {
    // --- Arrange ---
    $http = new Factory;
    $http->fake([
        '*' => $http->response(['rabbitmq_version' => '4.3.2']),
    ]);
    $client = new ManagementClient(
        new ConnectionConfig('events', [
            'username' => 'publisher',
            'password' => 'runtime-secret',
            'management' => [
                'url' => 'https://management.internal:15671',
                'username' => 'topology',
                'password' => 'control-secret',
                'ca_file' => __FILE__,
            ],
        ]),
        $http,
    );
    $sent = null;
    $options = null;

    // --- Act ---
    $client->pendingRequest()
        ->beforeSending(function (Request $request, array $requestOptions) use (&$sent, &$options): void {
            $sent = $request;
            $options = $requestOptions;
        })
        ->get('overview');

    // --- Assert ---
    expect($sent)->toBeInstanceOf(Request::class);
    expect($sent?->url())->toBe('https://management.internal:15671/api/overview');
    expect($sent?->header('Authorization'))->toBe([
        'Basic '.base64_encode('topology:control-secret'),
    ]);
    expect($options['verify'] ?? null)->toBe(__FILE__);
});

test('uses the system trust store and AMQP credentials when management overrides are absent', function (): void {
    // --- Arrange ---
    $http = new Factory;
    $http->fake([
        '*' => $http->response(['rabbitmq_version' => '4.3.2']),
    ]);
    $client = new ManagementClient(
        new ConnectionConfig('events', [
            'username' => 'publisher',
            'password' => 'runtime-secret',
            'ca_file' => __FILE__,
            'management' => [
                'url' => 'https://management.internal:15671/api',
            ],
        ]),
        $http,
    );
    $sent = null;
    $options = null;

    // --- Act ---
    $client->pendingRequest()
        ->beforeSending(function (Request $request, array $requestOptions) use (&$sent, &$options): void {
            $sent = $request;
            $options = $requestOptions;
        })
        ->get('overview');

    // --- Assert ---
    expect($sent?->header('Authorization'))->toBe([
        'Basic '.base64_encode('publisher:runtime-secret'),
    ]);
    expect($options['verify'] ?? null)->toBeTrue();
});

test('filters owned queues by a literal prefix with bounded low-cost pagination', function (): void {
    // --- Arrange ---
    $http = new Factory;
    $http->fake([
        '*' => $http->response([
            'page' => 1,
            'page_count' => 0,
            'items' => [],
        ]),
    ]);
    $client = new ManagementClient(
        new ConnectionConfig('events', []),
        $http,
    );

    // --- Act ---
    $queues = $client->queuesOwnedBy('warehouse-production');

    // --- Assert ---
    expect($queues)->toBe([]);
    $http->assertSent(function (Request $request): bool {
        parse_str(parse_url($request->url(), PHP_URL_QUERY) ?: '', $query);

        return $request->method() === 'GET'
            && parse_url($request->url(), PHP_URL_PATH) === '/api/queues/%2F'
            && $query === [
                'name' => '^warehouse\\-production\\-\\-',
                'use_regex' => 'true',
                'pagination' => 'true',
                'page' => '1',
                'page_size' => '500',
                'disable_stats' => 'true',
            ];
    });
});

test('returns owned queues from every Management API page', function (): void {
    // --- Arrange ---
    $http = new Factory;
    $firstPage = [['name' => 'warehouse-production--first']];
    $secondPage = [['name' => 'warehouse-production--second']];
    $http->fake([
        '*' => $http->sequence()
            ->push([
                'page' => 1,
                'page_count' => 2,
                'items' => $firstPage,
            ])
            ->push([
                'page' => 2,
                'page_count' => 2,
                'items' => $secondPage,
            ]),
    ]);
    $client = new ManagementClient(
        new ConnectionConfig('events', []),
        $http,
    );

    // --- Act ---
    $queues = $client->queuesOwnedBy('warehouse-production');

    // --- Assert ---
    expect($queues)->toBe([...$firstPage, ...$secondPage]);
    expect(
        $http->recorded()->map(function (array $pair): string {
            parse_str(parse_url($pair[0]->url(), PHP_URL_QUERY) ?: '', $query);

            return $query['page'];
        })->all(),
    )->toBe(['1', '2']);
});

test('rejects an invalid paginated queue response', function (): void {
    $http = new Factory;
    $http->fake([
        '*' => $http->response([
            'page' => 1,
            'items' => [],
        ]),
    ]);
    $client = new ManagementClient(
        new ConnectionConfig('events', []),
        $http,
    );

    expect(fn (): array => $client->queuesOwnedBy('warehouse-production'))
        ->toThrow(
            TopologyException::class,
            'RabbitMQ connection [events] Management API returned an invalid response while listing queues owned by prefix [warehouse-production].',
        );
});

test('reports Management API authentication and permission failures without credentials', function (int $status): void {
    $http = new Factory;
    $http->fake([
        '*' => $http->response(status: $status),
    ]);
    $client = new ManagementClient(
        new ConnectionConfig('events', [
            'host' => 'rabbit.internal',
            'username' => 'publisher',
            'password' => 'runtime-secret',
            'management' => [
                'url' => 'https://management.internal:15671',
                'username' => 'topology',
                'password' => 'control-secret',
            ],
        ]),
        $http,
    );

    expect(fn (): array => $client->overview())
        ->toThrow(function (TopologyException $exception) use ($status): void {
            expect($exception->retryable)->toBeFalse();
            expect($exception->getMessage())
                ->toBe("RabbitMQ connection [events] Management API returned HTTP $status while reading the broker version.")
                ->not->toContain('runtime-secret')
                ->not->toContain('control-secret');
        });
})->with([
    'authentication failure' => 401,
    'permission failure' => 403,
]);

test('preserves TLS request failure diagnostics without surfacing credentials', function (): void {
    $http = new Factory;
    $http->fake([
        '*' => Factory::failedConnection(
            'cURL error 60: SSL certificate problem: unable to get local issuer certificate',
        ),
    ]);
    $client = new ManagementClient(
        new ConnectionConfig('events', [
            'username' => 'publisher',
            'password' => 'runtime-secret',
            'management' => [
                'url' => 'https://management.internal:15671',
                'username' => 'topology',
                'password' => 'control-secret',
            ],
        ]),
        $http,
    );

    expect(fn (): array => $client->overview())
        ->toThrow(function (TopologyException $exception): void {
            expect($exception->retryable)->toBeTrue();
            expect($exception->getMessage())->toBe(
                'RabbitMQ connection [events] Management API request failed while reading the broker version.',
            );
            expect($exception->getPrevious()?->getMessage())->toContain('SSL certificate problem');

            $diagnostics = $exception->getMessage().' '.($exception->getPrevious()?->getMessage() ?? '');

            expect($diagnostics)
                ->not->toContain('runtime-secret')
                ->not->toContain('control-secret');
        });
});

test('propagates lazy management configuration errors without wrapping them in a retryable topology error', function (): void {
    $http = new Factory;
    $http->fake();
    $client = new ManagementClient(
        new ConnectionConfig('events', [
            'management' => [
                'url' => 'https://admin:secret@management.internal:15671/api',
            ],
        ]),
        $http,
    );

    expect(fn (): array => $client->overview())
        ->toThrow(ConfigurationException::class, 'setting [management.url]');
});

test('deletes an exchange with if-unused and treats a missing exchange as deleted', function (): void {
    $http = new Factory;
    $http->fake([
        '*' => $http->response(status: 404),
    ]);
    $client = new ManagementClient(new ConnectionConfig('events', []), $http);

    $client->deleteExchangeIfUnused('orders');

    $http->assertSent(function (Request $request): bool {
        parse_str(parse_url($request->url(), PHP_URL_QUERY) ?: '', $query);

        return $request->method() === 'DELETE'
            && parse_url($request->url(), PHP_URL_PATH) === '/api/exchanges/%2F/orders'
            && $query === ['if-unused' => 'true'];
    });
});

test('maps exchange-in-use delete rejections to a topic-has-bindings topology failure', function (int $status, array $body): void {
    $http = new Factory;
    $http->fake([
        '*' => $http->response($body, $status),
    ]);
    $client = new ManagementClient(new ConnectionConfig('events', []), $http);

    expect(fn () => $client->deleteExchangeIfUnused('orders'))
        ->toThrow(TopologyException::class, 'RabbitMQ topic [orders] cannot be deleted while it has bindings.');
})->with([
    'HTTP 412 precondition failed' => [412, []],
    'HTTP 400 precondition_failed body' => [400, ['error' => 'bad_request', 'reason' => "PRECONDITION_FAILED - exchange 'orders' in vhost '/' in use"]],
]);

test('does not misclassify unrelated HTTP 400 exchange delete failures as bindings', function (): void {
    $http = new Factory;
    $http->fake([
        '*' => $http->response(['error' => 'bad_request', 'reason' => 'invalid vhost encoding'], 400),
    ]);
    $client = new ManagementClient(new ConnectionConfig('events', []), $http);

    expect(fn () => $client->deleteExchangeIfUnused('orders'))
        ->toThrow(TopologyException::class, 'HTTP 400 while deleting topic [orders]');
});
