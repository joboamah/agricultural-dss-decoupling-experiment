<?php
// Subscriber (loosely coupled path): receives events from Redis Pub/Sub and builds the chart with the
// same build_chart() the synchronous endpoint uses. Several subscribers may run; Pub/Sub delivers every
// event to each of them, so a short Redis claim (SET NX) makes exactly one of them do the work.
// Pub/Sub is at-most-once: events published while a subscriber is down, or dropped when its output
// buffer overflows, are lost. The reconciler finds and recovers that work.
declare(strict_types=1);
require __DIR__ . '/../src/lib.php';

$worker = 'sub:' . gethostname() . ':' . getmypid();
$claimTtl = (int) env('CLAIM_TTL_S', '60');
$claims = redis_conn();
log_event(null, null, 'subscriber_start', $worker);

$handle = function (Redis $r, string $chan, string $msg) use ($worker, $claimTtl, $claims): void {
    $m = json_decode($msg, true);
    $id = (int) ($m['id'] ?? 0);
    if ($id <= 0) return;
    if (!$claims->set("exp:claim:$id", $worker, ['nx', 'ex' => $claimTtl])) return;   // another worker has it
    for ($attempt = 1; ; $attempt++) {
        try {
            build_chart(db(), $id, 'async', $worker);
            return;
        } catch (PDOException $e) {
            if ($attempt >= 2) { log_event($m['run_id'] ?? null, $id, 'chart_error', $e->getMessage()); $claims->del("exp:claim:$id"); return; }
            db(true);   // reconnect once (e.g. the connection timed out while idle)
        } catch (Throwable $e) {
            log_event($m['run_id'] ?? null, $id, 'chart_error', $e->getMessage());
            $claims->del("exp:claim:$id");
            return;
        }
    }
};

pcntl_async_signals(true);
pcntl_signal(SIGTERM, function () use ($worker) { log_event(null, null, 'subscriber_stop', $worker); exit(0); });

$sub = redis_conn();
$sub->setOption(Redis::OPT_READ_TIMEOUT, -1);
fwrite(STDERR, "$worker subscribed to " . CHANNEL . "\n");
$sub->subscribe([CHANNEL], $handle);
