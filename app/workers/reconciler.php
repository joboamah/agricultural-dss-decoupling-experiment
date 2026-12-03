<?php
// Reconciler (loosely coupled path): detects stored observations that have no chart output after a
// grace period (a lost Pub/Sub event, a crash between the write and the publish, a failed subscriber)
// and builds the chart itself (path 'recovery'). It uses only the stored data: it never reads the fault
// ground truth in exp_event. Work is idempotent (one output per observation) and claimed like the
// subscribers do, so the reconciler and a late subscriber do not both build the same chart.
declare(strict_types=1);
require __DIR__ . '/../src/lib.php';

$worker = 'rec:' . gethostname() . ':' . getmypid();
$interval = (float) env('RECONCILE_INTERVAL_S', '5');
$grace = (int) env('RECONCILE_GRACE_S', '30');
$claimTtl = (int) env('CLAIM_TTL_S', '60');
$claims = redis_conn();
log_event(null, null, 'reconciler_start', "$worker grace={$grace}s interval={$interval}s");

pcntl_async_signals(true);
pcntl_signal(SIGTERM, function () { exit(0); });

while (true) {
    try {
        $rows = db()->query("SELECT o.id, o.run_id FROM exp_observation o
                               JOIN exp_run r ON r.run_id = o.run_id AND r.mode = 'async' AND r.status IN ('running', 'draining')
                               LEFT JOIN exp_chart_output c ON c.observation_id = o.id
                              WHERE o.is_seed = 0 AND c.observation_id IS NULL
                                AND o.received_at < NOW(6) - INTERVAL $grace SECOND
                              ORDER BY o.id LIMIT 2000")->fetchAll();
        foreach ($rows as $r) {
            $id = (int) $r['id'];
            if (!$claims->set("exp:claim:$id", $worker, ['nx', 'ex' => $claimTtl])) continue;   // a subscriber is on it
            log_event($r['run_id'], $id, 'reconciler_detected');
            try {
                build_chart(db(), $id, 'recovery', $worker);
            } catch (Throwable $e) {
                log_event($r['run_id'], $id, 'chart_error', $e->getMessage());
                $claims->del("exp:claim:$id");
            }
        }
    } catch (PDOException $e) {
        fwrite(STDERR, "reconciler: {$e->getMessage()}\n");
        try { db(true); } catch (Throwable) {}
    }
    usleep((int) ($interval * 1e6));
}
