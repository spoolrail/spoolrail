<?php

declare(strict_types=1);

use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Channel\Frame;
use PhpAmqpLib\Exception\AMQPConnectionClosedException;
use PhpAmqpLib\Exception\AMQPHeartbeatMissedException;
use Spoolrail\Spoolrail\RabbitMq\ConsumerConnection;

test('returns ready open subscription channels in round-robin order without calling select', function (): void {
    // --- Arrange ---
    $connection = fakeConsumerConnection();
    $first = fakeChannel(open: true, queuedFrames: [new Frame(Frame::TYPE_METHOD, 1, 0, '')]);
    $closed = fakeChannel(open: false, queuedFrames: [new Frame(Frame::TYPE_METHOD, 2, 0, '')]);
    $second = fakeChannel(open: true, pendingMethods: [['60,60', '', null]]);
    $connection->channels = [0 => $connection, 1 => $first, 2 => $closed, 3 => $second];

    // --- Act ---
    $picks = [
        $connection->waitForAnyChannel(0.1),
        $connection->waitForAnyChannel(0.1),
        $connection->waitForAnyChannel(0.1),
    ];

    // --- Assert ---
    expect($picks)->toBe([$first, $second, $first]);
    expect($connection->selectCalls)->toBe([]);
});

test('splits timeouts of one second or longer into valid select seconds and microseconds', function (): void {
    // --- Arrange ---
    $connection = fakeConsumerConnection(selectResults: [0]);

    // --- Act ---
    $ready = $connection->waitForAnyChannel(1.25);

    // --- Assert ---
    expect($ready)->toBeNull();
    expect($connection->selectCalls)->toBe([[1, 250_000]]);
});

test('closes the socket and open channels when a server heartbeat is missed during idle select', function (): void {
    // --- Arrange ---
    $connection = fakeConsumerConnection(
        selectResults: [0],
        heartbeat: 5,
        lastFrame: microtime(true) - 12.0,
    );
    $channel = fakeChannel(open: true, connection: $connection, channelId: 1);
    $connection->channels = [0 => $connection, 1 => $channel];

    // --- Act / Assert ---
    expect(fn (): ?AMQPChannel => $connection->waitForAnyChannel(0.1))
        ->toThrow(AMQPHeartbeatMissedException::class);
    expect($connection->isConnected())->toBeFalse();
    expect($connection->socketClosed)->toBeTrue();
    expect($channel->is_open())->toBeFalse();
    expect($connection->channels)->toBe([0 => $connection]);
});

test('reads a full frame with the connection read timeout and enqueues it onto the target channel', function (): void {
    // --- Arrange ---
    $frame = new Frame(Frame::TYPE_METHOD, 2, 4, 'body');
    $connection = fakeConsumerConnection(
        selectResults: [1],
        frames: [$frame],
        readTimeout: 120.0,
    );
    $channel = fakeChannel(open: true);
    $connection->channels = [0 => $connection, 2 => $channel];

    // --- Act ---
    $ready = $connection->waitForAnyChannel(0.05);

    // --- Assert ---
    expect($ready)->toBe($channel);
    expect($connection->waitFrameTimeouts)->toBe([120.0]);
    expect($channel->queuedFrames())->toBe([$frame]);
});

test('skips server heartbeats and closed-channel frames and dispatches channel-zero methods', function (): void {
    // --- Arrange ---
    $channelZeroMethod = new Frame(Frame::TYPE_METHOD, 0, 4, 'clse');
    $connection = fakeConsumerConnection(
        selectResults: [1, 1, 1],
        frames: [
            new Frame(Frame::TYPE_HEARTBEAT, 0, 0, ''),
            new Frame(Frame::TYPE_METHOD, 99, 0, ''),
            $channelZeroMethod,
        ],
        readTimeout: 60.0,
        onChannelZeroWait: static function (): never {
            throw new AMQPConnectionClosedException('Server closed connection.');
        },
    );

    // --- Act / Assert ---
    expect(fn (): ?AMQPChannel => $connection->waitForAnyChannel(1.0))
        ->toThrow(AMQPConnectionClosedException::class, 'Server closed connection.');
    expect($connection->channelZeroWaitTimeouts)->toBe([60.0]);
});

function fakeConsumerConnection(
    array $selectResults = [],
    array $frames = [],
    int $heartbeat = 0,
    float $lastFrame = 0.0,
    float $readTimeout = 3.0,
    ?Closure $onChannelZeroWait = null,
): ConsumerConnection {
    return new class($selectResults, $frames, $heartbeat, $lastFrame, $readTimeout, $onChannelZeroWait) extends ConsumerConnection
    {
        /** @var list<array{?int, int}> */
        public array $selectCalls = [];

        /** @var list<int|float|null> */
        public array $waitFrameTimeouts = [];

        /** @var list<int|float|null> */
        public array $channelZeroWaitTimeouts = [];

        public bool $socketClosed = false;

        /**
         * @param  list<int>  $selectResults
         * @param  list<Frame>  $frames
         */
        public function __construct(
            private array $selectResults,
            private array $frames,
            int $heartbeat,
            float $lastFrame,
            private float $readTimeout,
            private ?Closure $onChannelZeroWait,
        ) {
            $this->frame_queue = new SplQueue;
            $this->method_queue = [];
            $this->heartbeat = $heartbeat;
            $this->last_frame = $lastFrame;
            $this->is_connected = true;
            $this->channels = [0 => $this];
        }

        public function __destruct() {}

        public function select(?int $sec, int $usec = 0): int
        {
            $this->selectCalls[] = [$sec, $usec];

            return array_shift($this->selectResults) ?? 0;
        }

        public function getReadTimeout(): float
        {
            return $this->readTimeout;
        }

        public function wait($allowed_methods = null, $non_blocking = false, $timeout = 0): mixed
        {
            $this->channelZeroWaitTimeouts[] = $timeout;

            if (! $this->frame_queue->isEmpty()) {
                $this->frame_queue->dequeue();
            }

            if ($this->onChannelZeroWait instanceof Closure) {
                return ($this->onChannelZeroWait)();
            }

            return null;
        }

        protected function close_socket(): void
        {
            $this->socketClosed = true;
        }

        protected function wait_frame($timeout = 0): Frame
        {
            $this->waitFrameTimeouts[] = $timeout;

            $frame = array_shift($this->frames);

            if (! $frame instanceof Frame) {
                throw new RuntimeException('No test frame available.');
            }

            return $frame;
        }
    };
}

/**
 * @param  list<Frame>  $queuedFrames
 * @param  list<mixed>  $pendingMethods
 */
function fakeChannel(
    bool $open = true,
    array $queuedFrames = [],
    array $pendingMethods = [],
    ?ConsumerConnection $connection = null,
    ?int $channelId = null,
): AMQPChannel {
    return new class($open, $queuedFrames, $pendingMethods, $connection, $channelId) extends AMQPChannel
    {
        /**
         * @param  list<Frame>  $queuedFrames
         * @param  list<mixed>  $pendingMethods
         */
        public function __construct(
            bool $open,
            array $queuedFrames,
            array $pendingMethods,
            ?ConsumerConnection $connection,
            ?int $channelId,
        ) {
            $this->is_open = $open;
            $this->connection = $connection;
            $this->channel_id = $channelId;
            $this->frame_queue = new SplQueue;
            $this->method_queue = $pendingMethods;

            foreach ($queuedFrames as $frame) {
                $this->frame_queue->enqueue($frame);
            }
        }

        /**
         * @return list<Frame>
         */
        public function queuedFrames(): array
        {
            $frames = [];

            foreach ($this->frame_queue as $frame) {
                $frames[] = $frame;
            }

            return $frames;
        }
    };
}
