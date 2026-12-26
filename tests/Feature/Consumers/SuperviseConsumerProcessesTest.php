<?php

declare(strict_types=1);

use Illuminate\Filesystem\Filesystem;
use Spoolrail\Spoolrail\Facades\Spoolrail;
use Spoolrail\Spoolrail\Message;
use Spoolrail\Spoolrail\Tests\Concerns\InteractsWithRabbitMq;
use Spoolrail\Spoolrail\Tests\Fixtures\FileRecordingMessageHandler;
use Symfony\Component\Process\Process;

uses(InteractsWithRabbitMq::class);

beforeEach(function (): void {
    config()->set('spoolrail.default', 'rabbitmq');
    config()->set('spoolrail.prefix', 'spoolrail-proc');
});

test('terminates a supervised RabbitMQ consumer cleanly and leaves no child process', function (): void {
    // --- Arrange ---
    Spoolrail::subscribe('orders', 'warehouse-orders', FileRecordingMessageHandler::class);
    $this->artisan('spoolrail:ensure-topology')->assertSuccessful();

    $workspace = createProcessTestWorkspace();
    $env = supervisedProcessEnvironment($workspace);
    $supervisor = startSupervisedConsumerProcess($env);
    $childPid = null;

    try {
        $childPid = waitForChildPid($workspace['child_pid_file'], $supervisor);

        Spoolrail::publish('orders', Message::make('order.created', ['order_id' => 42]));

        $handled = waitForHandledMessages($workspace['handled_file'], 1, $supervisor);

        // --- Act ---
        $terminate = runFixtureArtisan(['spoolrail:terminate'], $env);
        $supervisor->wait();

        // --- Assert ---
        expect($terminate->getExitCode())->toBe(0);
        expect($supervisor->getExitCode())->toBe(0);
        expect($handled)->toHaveCount(1);
        expect($handled[0]['payload'])->toBe(['order_id' => 42]);
        expect(waitForProcessExit($childPid, timeoutSeconds: 5.0))->toBeTrue();
    } finally {
        cleanupSupervisedProcesses($supervisor, $childPid, $workspace['directory']);
    }
});

test('stops the child RabbitMQ consumer when the supervisor process is killed', function (): void {
    // --- Arrange ---
    Spoolrail::subscribe('orders', 'warehouse-orders', FileRecordingMessageHandler::class);
    $this->artisan('spoolrail:ensure-topology')->assertSuccessful();

    $workspace = createProcessTestWorkspace();
    $env = supervisedProcessEnvironment($workspace);
    $supervisor = startSupervisedConsumerProcess($env);
    $childPid = null;

    try {
        $childPid = waitForChildPid($workspace['child_pid_file'], $supervisor);

        Spoolrail::publish('orders', Message::make('order.created', ['order_id' => 99]));

        $handled = waitForHandledMessages($workspace['handled_file'], 1, $supervisor);

        // --- Act ---
        $supervisor->signal(SIGKILL);
        $supervisor->wait();

        // --- Assert ---
        expect($handled)->toHaveCount(1);
        expect($handled[0]['payload'])->toBe(['order_id' => 99]);
        expect(waitForProcessExit($childPid, timeoutSeconds: 5.0))->toBeTrue();
    } finally {
        cleanupSupervisedProcesses($supervisor, $childPid, $workspace['directory']);
    }
});

/**
 * @return array{directory: string, storage: string, child_pid_file: string, handled_file: string}
 */
function createProcessTestWorkspace(): array
{
    $directory = sys_get_temp_dir().'/spoolrail-proc-'.bin2hex(random_bytes(8));
    $storage = "$directory/storage";

    mkdir("$storage/framework", 0755, true);
    mkdir("$directory/bootstrap/cache", 0755, true);

    return [
        'directory' => $directory,
        'storage' => $storage,
        'child_pid_file' => "$directory/child.pid",
        'handled_file' => "$directory/handled.jsonl",
    ];
}

/**
 * @param  array{directory: string, storage: string, child_pid_file: string, handled_file: string}  $workspace
 * @return array<string, string>
 */
function supervisedProcessEnvironment(array $workspace): array
{
    return [
        'APP_PACKAGES_CACHE' => "{$workspace['directory']}/bootstrap/cache/packages.php",
        'APP_SERVICES_CACHE' => "{$workspace['directory']}/bootstrap/cache/services.php",
        'SPOOLRAIL_PREFIX' => (string) config('spoolrail.prefix'),
        'RABBITMQ_HOST' => (string) config('spoolrail.connections.rabbitmq.host'),
        'RABBITMQ_PORT' => (string) config('spoolrail.connections.rabbitmq.port'),
        'RABBITMQ_USERNAME' => (string) config('spoolrail.connections.rabbitmq.username'),
        'RABBITMQ_PASSWORD' => (string) config('spoolrail.connections.rabbitmq.password'),
        'RABBITMQ_VHOST' => (string) config('spoolrail.connections.rabbitmq.vhost'),
        'RABBITMQ_MANAGEMENT_URL' => (string) config('spoolrail.connections.rabbitmq.management.url'),
        'SPOOLRAIL_TEST_STORAGE_PATH' => $workspace['storage'],
        'SPOOLRAIL_TEST_CHILD_PID_FILE' => $workspace['child_pid_file'],
        'SPOOLRAIL_TEST_HANDLED_FILE' => $workspace['handled_file'],
    ];
}

function fixtureArtisanPath(): string
{
    return dirname(__DIR__, 2).'/Fixtures/processes/consumer-app/artisan';
}

/**
 * @param  array<string, string>  $env
 */
function startSupervisedConsumerProcess(array $env): Process
{
    $process = new Process(
        [PHP_BINARY, fixtureArtisanPath(), 'spoolrail'],
        env: $env,
        timeout: 30,
    );
    $process->start();

    return $process;
}

/**
 * @param  list<string>  $arguments
 * @param  array<string, string>  $env
 */
function runFixtureArtisan(array $arguments, array $env): Process
{
    $process = new Process(
        [PHP_BINARY, fixtureArtisanPath(), ...$arguments],
        env: $env,
        timeout: 15,
    );
    $process->run();

    return $process;
}

function waitForChildPid(string $path, Process $supervisor, float $timeoutSeconds = 10.0): int
{
    $deadline = microtime(true) + $timeoutSeconds;

    while (microtime(true) < $deadline) {
        if (! $supervisor->isRunning()) {
            throw new RuntimeException(
                'Supervisor exited before starting a child: '.$supervisor->getOutput().$supervisor->getErrorOutput(),
            );
        }

        if (is_file($path)) {
            $pid = trim((string) file_get_contents($path));

            if (ctype_digit($pid) && (int) $pid > 0) {
                return (int) $pid;
            }
        }

        usleep(50_000);
    }

    throw new RuntimeException(
        'Timed out waiting for supervised consumer child PID: '.$supervisor->getOutput().$supervisor->getErrorOutput(),
    );
}

/**
 * @return list<array<string, mixed>>
 */
function waitForHandledMessages(
    string $path,
    int $expectedCount,
    Process $supervisor,
    float $timeoutSeconds = 10.0,
): array {
    $deadline = microtime(true) + $timeoutSeconds;

    while (microtime(true) < $deadline) {
        if (is_file($path)) {
            $lines = array_values(array_filter(
                explode("\n", (string) file_get_contents($path)),
                static fn (string $line): bool => $line !== '',
            ));

            if (count($lines) >= $expectedCount) {
                /** @var list<array<string, mixed>> $decoded */
                $decoded = array_map(
                    static fn (string $line): array => json_decode($line, true, flags: JSON_THROW_ON_ERROR),
                    $lines,
                );

                return $decoded;
            }
        }

        if (! $supervisor->isRunning()) {
            throw new RuntimeException(
                'Supervisor exited before handling messages: '.$supervisor->getOutput().$supervisor->getErrorOutput(),
            );
        }

        usleep(50_000);
    }

    throw new RuntimeException(
        'Timed out waiting for handled messages: '.$supervisor->getOutput().$supervisor->getErrorOutput(),
    );
}

function waitForProcessExit(int $pid, float $timeoutSeconds = 5.0): bool
{
    $deadline = microtime(true) + $timeoutSeconds;

    while (microtime(true) < $deadline) {
        if (! posix_kill($pid, 0)) {
            return true;
        }

        usleep(50_000);
    }

    return ! posix_kill($pid, 0);
}

function cleanupSupervisedProcesses(Process $supervisor, ?int $childPid, string $directory): void
{
    if ($supervisor->isRunning()) {
        $supervisor->stop(timeout: 0, signal: SIGKILL);
    }

    if ($childPid !== null && posix_kill($childPid, 0)) {
        posix_kill($childPid, SIGKILL);
        waitForProcessExit($childPid, timeoutSeconds: 2.0);
    }

    (new Filesystem)->deleteDirectory($directory);
}
