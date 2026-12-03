<?php
// Tightly coupled ingestion: store the observation, build its chart in the same request, then answer.
// HTTP 200 here means the downstream work is done.
declare(strict_types=1);
require '/srv/exp/src/lib.php';

if ($_SERVER['REQUEST_METHOD'] !== 'POST') json_out(405, ['error' => 'POST only']);
$o = read_request();
try {
    $db = db();
    $id = insert_observation($db, $o);
} catch (Throwable $e) {
    log_event($o['run_id'], null, 'store_error', $e->getMessage());
    json_out(500, ['error' => 'not stored']);
}
try {
    $c = build_chart($db, $id, 'sync', gethostname() . ':' . getmypid());
} catch (Throwable $e) {
    log_event($o['run_id'], $id, 'chart_error', $e->getMessage());
    json_out(500, ['error' => 'stored, chart failed', 'id' => $id]);
}
json_out(200, ['id' => $id, 'mode' => 'sync', 'stored' => true, 'chart' => true, 'sha' => $c['sha']]);
