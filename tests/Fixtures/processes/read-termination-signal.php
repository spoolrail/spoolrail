<?php

declare(strict_types=1);

use Illuminate\Foundation\Application;
use Spoolrail\Spoolrail\Subscriptions\TerminationSignal;

require dirname(__DIR__, 3).'/vendor/autoload.php';

$directory = $argv[1] ?? '';
$hostname = $argv[2] ?? '';
$signal = new TerminationSignal(new Application, $directory, $hostname);

fwrite(STDOUT, $signal->current() ?? '');
