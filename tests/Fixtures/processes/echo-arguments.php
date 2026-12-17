<?php

declare(strict_types=1);

fwrite(STDOUT, json_encode(array_slice($argv, 1), JSON_THROW_ON_ERROR));
