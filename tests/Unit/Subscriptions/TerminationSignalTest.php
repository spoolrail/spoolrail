<?php

declare(strict_types=1);

use Illuminate\Filesystem\Filesystem;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;
use Spoolrail\Spoolrail\Subscriptions\TerminationSignal;
use Symfony\Component\Process\Process;

test('shares a termination generation only with consumer processes on the same host', function (): void {
    // --- Arrange ---
    $directory = sys_get_temp_dir().'/spoolrail-termination-'.bin2hex(random_bytes(8));
    $files = new Filesystem;
    $signal = new TerminationSignal(app(), $directory, 'consumer-01');
    $sameHost = new Process([
        PHP_BINARY,
        dirname(__DIR__, 2).'/Fixtures/processes/read-termination-signal.php',
        $directory,
        'consumer-01',
    ]);
    $otherHost = new Process([
        PHP_BINARY,
        dirname(__DIR__, 2).'/Fixtures/processes/read-termination-signal.php',
        $directory,
        'consumer-02',
    ]);

    try {
        // --- Act ---
        $signal->broadcast();
        $sameHost->mustRun();
        $otherHost->mustRun();
        $generation = $signal->current();

        // --- Assert ---
        expect($generation)->toBeString();
        expect($sameHost->getOutput())->toBe($generation);
        expect($otherHost->getOutput())->toBe('');

        $signalPath = $directory.'/spoolrail-terminate-'.hash('xxh128', 'consumer-01');

        expect(fileperms($signalPath) & 0777)->toBe(0644);
        expect(glob($directory.'/.*.tmp') ?: [])->toBe([]);
    } finally {
        $files->deleteDirectory($directory);
    }
});

test('returns null without creating files or directories when no termination signal exists', function (): void {
    // --- Arrange ---
    config()->set('cache.default', 'null');
    $directory = sys_get_temp_dir().'/spoolrail-termination-missing-'.bin2hex(random_bytes(8));
    $signal = new TerminationSignal(app(), $directory.'/framework', 'consumer-01');

    // --- Act ---
    $generation = $signal->current();

    // --- Assert ---
    expect($generation)->toBeNull();
    expect(is_dir($directory))->toBeFalse();
});

test('does not trigger php warnings when polling a missing termination signal', function (): void {
    // --- Arrange ---
    $directory = sys_get_temp_dir().'/spoolrail-termination-silent-'.bin2hex(random_bytes(8));
    $files = new Filesystem;
    $files->makeDirectory($directory, 0755, true);
    $signal = new TerminationSignal(app(), $directory, 'consumer-01');
    $warnings = [];

    set_error_handler(static function (int $severity, string $message) use (&$warnings): bool {
        $warnings[] = $message;

        return true;
    });

    try {
        // --- Act ---
        $generation = $signal->current();

        // --- Assert ---
        expect($generation)->toBeNull();
        expect($warnings)->toBe([]);
    } finally {
        restore_error_handler();
        $files->deleteDirectory($directory);
    }
});

test('stays anchored to the shared storage directory after a symlinked release directory is removed', function (): void {
    // --- Arrange ---
    $root = sys_get_temp_dir().'/spoolrail-termination-symlink-'.bin2hex(random_bytes(8));
    $files = new Filesystem;
    $sharedStorage = "$root/shared/storage";
    $sharedFramework = "$sharedStorage/framework";
    $releaseDirectory = "$root/releases/1";

    $files->makeDirectory($sharedStorage, 0755, true);
    $files->makeDirectory($releaseDirectory, 0755, true);
    symlink($sharedStorage, "$releaseDirectory/storage");

    $consumerSignal = new TerminationSignal(app(), "$releaseDirectory/storage/framework", 'consumer-01');
    $deploySignal = new TerminationSignal(app(), $sharedFramework, 'consumer-01');

    try {
        // --- Act ---
        $files->deleteDirectory($releaseDirectory);
        $deploySignal->broadcast();
        $generation = $consumerSignal->current();

        // --- Assert ---
        expect($generation)->toBe($deploySignal->current());
        expect($generation)->toBeString();
    } finally {
        $files->deleteDirectory($root);
    }
});

test('treats an empty termination signal file as absent', function (): void {
    // --- Arrange ---
    $directory = sys_get_temp_dir().'/spoolrail-termination-empty-'.bin2hex(random_bytes(8));
    $files = new Filesystem;
    $files->makeDirectory($directory, 0755, true);
    file_put_contents($directory.'/spoolrail-terminate-'.hash('xxh128', 'consumer-01'), " \n ");
    $signal = new TerminationSignal(app(), $directory, 'consumer-01');

    try {
        // --- Act ---
        $generation = $signal->current();

        // --- Assert ---
        expect($generation)->toBeNull();
    } finally {
        $files->deleteDirectory($directory);
    }
});

test('throws a consumer exception when the termination signal file cannot be read', function (): void {
    // --- Arrange ---
    $directory = sys_get_temp_dir().'/spoolrail-termination-permission-'.bin2hex(random_bytes(8));
    $files = new Filesystem;
    $files->makeDirectory($directory, 0755, true);
    $signalPath = $directory.'/spoolrail-terminate-'.hash('xxh128', 'consumer-01');
    file_put_contents($signalPath, 'generation');
    chmod($signalPath, 0000);
    $signal = new TerminationSignal(app(), $directory, 'consumer-01');

    try {
        if (is_readable($signalPath)) {
            $this->markTestSkipped('Current user can read mode 0000 files.');
        }

        // --- Act / Assert ---
        expect(fn (): ?string => $signal->current())
            ->toThrow(
                ConsumerException::class,
                'Spoolrail could not read the consumer termination signal.',
            );
    } finally {
        @chmod($signalPath, 0644);
        $files->deleteDirectory($directory);
    }
});

test('throws a consumer exception when the termination signal path is a directory', function (): void {
    // --- Arrange ---
    $directory = sys_get_temp_dir().'/spoolrail-termination-unreadable-'.bin2hex(random_bytes(8));
    $files = new Filesystem;
    $files->makeDirectory(
        $directory.'/spoolrail-terminate-'.hash('xxh128', 'consumer-01'),
        0755,
        true,
    );
    $signal = new TerminationSignal(app(), $directory, 'consumer-01');

    try {
        // --- Act / Assert ---
        expect(fn (): ?string => $signal->current())
            ->toThrow(
                ConsumerException::class,
                'Spoolrail could not read the consumer termination signal.',
            );
    } finally {
        $files->deleteDirectory($directory);
    }
});

test('throws a consumer exception when the termination signal cannot be stored', function (): void {
    // --- Arrange ---
    $blockingFile = sys_get_temp_dir().'/spoolrail-termination-blocked-'.bin2hex(random_bytes(8));
    file_put_contents($blockingFile, 'not a directory');
    $signal = new TerminationSignal(app(), $blockingFile, 'consumer-01');

    try {
        // --- Act / Assert ---
        expect(fn () => $signal->broadcast())
            ->toThrow(
                ConsumerException::class,
                'Spoolrail could not store the consumer termination signal.',
            );
    } finally {
        @unlink($blockingFile);
    }
});
