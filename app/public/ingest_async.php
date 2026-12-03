<?php
// Loosely coupled ingestion: store the observation, publish an event on Redis Pub/Sub, then answer.
// HTTP 200 here means "stored"; the chart is built later by a subscriber (or by the reconciler if the
// event is lost). The body says whether the event was published and how many subscribers received it.
declare(strict_types=1);
require '/srv/exp/src/lib.php';

if ($_SERVER['REQUEST_METHOD'] !== 'POST') json_out(405, ['error' => 'POST only']);
$o = read_request();
try {
    $id = insert_observation(db(), $o);
} catch (Throwable $e) {
    log_event($o['run_id'], null, 'store_error', $e->getMessage());
    json_out(500, ['error' => 'not stored']);
}

// Fault injection (only when ALLOW_FAULTS=1): behave as if the process died between the database write
// and the publish. The event row is ground truth for the analysis; the reconciler never reads it.
if (env('ALLOW_FAULTS') === '1' && ($_SERVER['HTTP_X_EXP_FAULT'] ?? '') === 'skip-publish') {
    log_event($o['run_id'], $id, 'fault_publish_skipped');
    json_out(200, ['id' => $id, 'mode' => 'async', 'stored' => true, 'published' => false, 'receivers' => 0]);
}

try {
    $receivers = (int) redis_conn()->publish(CHANNEL, json_encode(['id' => $id, 'run_id' => $o['run_id']]));
} catch (Throwable $e) {
    log_event($o['run_id'], $id, 'publish_error', $e->getMessage());
    json_out(200, ['id' => $id, 'mode' => 'async', 'stored' => true, 'published' => false, 'receivers' => 0]);
}
if ($receivers === 0) log_event($o['run_id'], $id, 'publish_no_subscriber');   // Pub/Sub drops it: nobody listening
json_out(200, ['id' => $id, 'mode' => 'async', 'stored' => true, 'published' => true, 'receivers' => $receivers]);
