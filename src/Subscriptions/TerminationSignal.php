<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Subscriptions;

use Illuminate\Contracts\Foundation\Application;
use RuntimeException;
use Spoolrail\Spoolrail\Exceptions\ConsumerException;

class TerminationSignal
{
    private const string FILE_PREFIX = 'spoolrail-terminate-';

    private string $directory;

    private string $hostname;

    public function __construct(
        Application $app,
        ?string $directory = null,
        ?string $hostname = null,
    ) {
        $this->directory = $this->canonicalizeDirectory($directory ?? $app->storagePath('framework'));
        $this->hostname = $hostname ?? gethostname() ?: php_uname('n');
    }

    public function current(): ?string
    {
        $path = $this->path();

        if ($this->isMissingFile($path)) {
            return null;
        }

        error_clear_last();
        $contents = @file_get_contents($path);

        if (is_string($contents)) {
            return $this->parseGeneration($contents, $path);
        }

        clearstatcache(true, $path);

        if (! file_exists($path) && is_dir($this->directory) && is_executable($this->directory)) {
            return null;
        }

        throw ConsumerException::terminationSignalCouldNotBeRead(
            $this->lastError("Unable to read termination signal [$path]."),
        );
    }

    private function parseGeneration(string $contents, string $path): ?string
    {
        $generation = trim($contents);

        if ($generation !== '') {
            return $generation;
        }

        clearstatcache(true, $path);

        if (! is_dir($path)) {
            return null;
        }

        throw ConsumerException::terminationSignalCouldNotBeRead(
            new RuntimeException("Termination signal path [$path] is a directory."),
        );
    }

    public function broadcast(): void
    {
        $this->ensureDirectoryExists();

        $generation = bin2hex(random_bytes(16));
        $temporaryPath = $this->temporaryPath();

        try {
            $this->writeTemporaryFile($temporaryPath, $generation);
            $this->replaceSignalFile($temporaryPath);
        } catch (ConsumerException $exception) {
            @unlink($temporaryPath);

            throw $exception;
        }
    }

    private function ensureDirectoryExists(): void
    {
        clearstatcache(true, $this->directory);

        if (is_dir($this->directory)) {
            return;
        }

        error_clear_last();

        if (! @mkdir($this->directory, 0755, true) && ! is_dir($this->directory)) {
            throw ConsumerException::terminationSignalWasNotStored(
                $this->lastError("Unable to create termination signal directory [$this->directory]."),
            );
        }

        $this->directory = $this->canonicalizeDirectory($this->directory);
    }

    private function writeTemporaryFile(string $temporaryPath, string $generation): void
    {
        error_clear_last();
        $handle = @fopen($temporaryPath, 'xb');

        if ($handle === false) {
            throw ConsumerException::terminationSignalWasNotStored(
                $this->lastError("Unable to create temporary termination signal [$temporaryPath]."),
            );
        }

        try {
            error_clear_last();
            $written = @fwrite($handle, $generation);

            if ($written !== strlen($generation)) {
                throw ConsumerException::terminationSignalWasNotStored(
                    $this->lastError("Unable to write temporary termination signal [$temporaryPath]."),
                );
            }
        } finally {
            @fclose($handle);
        }
    }

    private function replaceSignalFile(string $temporaryPath): void
    {
        error_clear_last();

        if (! @chmod($temporaryPath, 0644)) {
            throw ConsumerException::terminationSignalWasNotStored(
                $this->lastError("Unable to set permissions on termination signal [$temporaryPath]."),
            );
        }

        $path = $this->path();
        error_clear_last();

        if (! @rename($temporaryPath, $path)) {
            throw ConsumerException::terminationSignalWasNotStored(
                $this->lastError("Unable to store termination signal [$path]."),
            );
        }
    }

    private function isMissingFile(string $path): bool
    {
        clearstatcache(true, $path);
        clearstatcache(true, $this->directory);

        if (file_exists($path)) {
            return false;
        }

        if (! is_dir($this->directory)) {
            return ! file_exists($this->directory);
        }

        return is_executable($this->directory);
    }

    private function canonicalizeDirectory(string $directory): string
    {
        $resolved = realpath($directory);

        if ($resolved !== false) {
            return $resolved;
        }

        $trimmed = rtrim($directory, '/\\');

        if ($trimmed === '') {
            return $directory;
        }

        $segments = [];
        $current = $trimmed;

        while (true) {
            $parent = dirname($current);

            if ($parent === $current) {
                return $trimmed;
            }

            array_unshift($segments, basename($current));
            $resolvedParent = realpath($parent);

            if ($resolvedParent !== false) {
                return rtrim($resolvedParent, '/\\')
                    .DIRECTORY_SEPARATOR
                    .implode(DIRECTORY_SEPARATOR, $segments);
            }

            $current = $parent;
        }
    }

    private function path(): string
    {
        return $this->directory
            .DIRECTORY_SEPARATOR
            .self::FILE_PREFIX
            .hash('xxh128', $this->hostname);
    }

    private function temporaryPath(): string
    {
        return $this->directory
            .DIRECTORY_SEPARATOR
            .'.'
            .self::FILE_PREFIX
            .bin2hex(random_bytes(8))
            .'.tmp';
    }

    private function lastError(string $fallback): RuntimeException
    {
        $error = error_get_last();

        return new RuntimeException($error['message'] ?? $fallback);
    }
}
