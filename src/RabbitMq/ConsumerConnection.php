<?php

declare(strict_types=1);

namespace Spoolrail\Spoolrail\RabbitMq;

use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Channel\Frame;
use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Exception\AMQPHeartbeatMissedException;
use PhpAmqpLib\Exception\AMQPTimeoutException;

/**
 * Subclasses AMQPStreamConnection to multiplex per-subscription channels without non-blocking wait().
 * Relies on php-amqplib 3.x protected frame_queue, last_frame, and wait_frame internals.
 *
 * @internal
 */
class ConsumerConnection extends AMQPStreamConnection
{
    private int $lastReadyChannelId = 0;

    public function waitForAnyChannel(float $timeout): ?AMQPChannel
    {
        $this->drainConnectionChannel();

        if (($readyChannel = $this->nextReadyChannel()) instanceof AMQPChannel) {
            return $readyChannel;
        }

        $remaining = max(0.0, $timeout);
        $deadline = microtime(true) + $remaining;

        while (true) {
            [$sec, $usec] = $this->splitTimeout($remaining);

            if ($this->select($sec, $usec) === 0) {
                $this->checkServerHeartbeat();

                return null;
            }

            if (($readyChannel = $this->routeFrame($this->readFrame())) instanceof AMQPChannel) {
                return $readyChannel;
            }

            $remaining = $deadline - microtime(true);

            if ($remaining <= 0.0) {
                return null;
            }
        }
    }

    private function routeFrame(Frame $frame): ?AMQPChannel
    {
        $this->last_frame = microtime(true);
        $frameChannel = $frame->getChannel();

        if ($frameChannel === 0) {
            return $this->handleConnectionFrame($frame);
        }

        $target = $this->channels[$frameChannel] ?? null;

        if (! $target instanceof AMQPChannel || ! $target->is_open()) {
            return null;
        }

        $target->frame_queue->enqueue($frame);
        $this->lastReadyChannelId = $frameChannel;

        return $target;
    }

    private function handleConnectionFrame(Frame $frame): ?AMQPChannel
    {
        if ($frame->isHeartbeat()) {
            return null;
        }

        $this->frame_queue->enqueue($frame);

        if ($frame->isMethod()) {
            $this->wait(null, false, $this->getReadTimeout());
        }

        return $this->nextReadyChannel();
    }

    private function drainConnectionChannel(): void
    {
        while ($this->hasPendingMethods() || ! $this->frame_queue->isEmpty()) {
            $this->wait(null, false, $this->getReadTimeout());
        }
    }

    private function nextReadyChannel(): ?AMQPChannel
    {
        $after = [];
        $before = [];

        foreach ($this->channels as $id => $channel) {
            if (! is_int($id) || $id <= 0 || ! $channel instanceof AMQPChannel || ! $channel->is_open()) {
                continue;
            }

            if (! $this->channelHasBufferedData($channel)) {
                continue;
            }

            if ($id > $this->lastReadyChannelId) {
                $after[$id] = $channel;
            } else {
                $before[$id] = $channel;
            }
        }

        $candidates = $after !== [] ? $after : $before;

        if ($candidates === []) {
            return null;
        }

        ksort($candidates);
        $id = array_key_first($candidates);
        $this->lastReadyChannelId = $id;

        return $candidates[$id];
    }

    private function channelHasBufferedData(AMQPChannel $channel): bool
    {
        return $channel->hasPendingMethods() || ! $channel->frame_queue->isEmpty();
    }

    private function readFrame(): Frame
    {
        try {
            return $this->wait_frame($this->getReadTimeout());
        } catch (AMQPTimeoutException $exception) {
            $this->checkServerHeartbeat();

            throw $exception;
        }
    }

    private function checkServerHeartbeat(): void
    {
        if (
            $this->heartbeat > 0
            && $this->last_frame > 0
            && microtime(true) - ($this->heartbeat * 2) > $this->last_frame
        ) {
            $this->setIsConnected(false);

            throw new AMQPHeartbeatMissedException('Missed server heartbeat');
        }
    }

    /**
     * @return array{int, int}
     */
    private function splitTimeout(float $timeout): array
    {
        $sec = (int) floor($timeout);
        $usec = (int) round(($timeout - $sec) * 1_000_000);

        if ($usec >= 1_000_000) {
            $sec++;
            $usec -= 1_000_000;
        }

        return [$sec, $usec];
    }
}
