<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\Tests\Fixtures;

use Spoolrail\Spoolrail\Contracts\MessageHandler;
use Spoolrail\Spoolrail\Message;

class FileRecordingMessageHandler implements MessageHandler
{
    public function handle(Message $message): void
    {
        $path = getenv('SPOOLRAIL_TEST_HANDLED_FILE');

        if (! is_string($path) || $path === '') {
            return;
        }

        file_put_contents(
            $path,
            json_encode([
                'id' => $message->id,
                'type' => $message->type,
                'payload' => $message->payload,
                'subscription' => $message->transport?->subscription,
            ], JSON_THROW_ON_ERROR)."\n",
            FILE_APPEND | LOCK_EX,
        );
    }
}
