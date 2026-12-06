<?php declare(strict_types=1);

// Mirrors JsonSerializer::serialize in v2.13.1. Run this with PHP 8.2 or newer.
echo json_encode([
    'title' => 'Событие/注文',
    'items' => [8, true, null],
    'count' => 42,
], JSON_THROW_ON_ERROR), PHP_EOL;
