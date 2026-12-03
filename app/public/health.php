<?php
// Health and configuration of the app container, recorded with every experiment.
declare(strict_types=1);
require '/srv/exp/src/lib.php';

$ok = true;
$checks = [];
try { db()->query('SELECT 1'); $checks['db'] = 'ok'; } catch (Throwable $e) { $ok = false; $checks['db'] = $e->getMessage(); }
try { redis_conn()->ping(); $checks['redis'] = 'ok'; } catch (Throwable $e) { $ok = false; $checks['redis'] = $e->getMessage(); }
json_out($ok ? 200 : 503, [
    'ok' => $ok, 'checks' => $checks, 'php' => PHP_VERSION,
    'apache_max_workers' => (int) env('APACHE_MAX_WORKERS', '0'),
    'chart_window' => (int) env('CHART_WINDOW', '288'),
    'allow_faults' => env('ALLOW_FAULTS') === '1',
    'hostname' => gethostname(),
]);
