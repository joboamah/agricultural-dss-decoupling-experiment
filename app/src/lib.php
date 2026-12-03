<?php
// Shared code for both ingestion paths, the subscribers and the reconciler.
// The chart builder below is the single definition of the downstream work: the synchronous endpoint
// calls it inline, the subscribers and the reconciler call the same function.

declare(strict_types=1);

const CHANNEL = 'exp:observations';

function env(string $k, string $default = ''): string
{
    $v = getenv($k);
    return ($v === false || $v === '') ? $default : $v;
}

function db(bool $fresh = false): PDO
{
    static $pdo = null;
    if ($pdo === null || $fresh) {
        $dsn = sprintf('mysql:host=%s;port=%s;dbname=%s;charset=utf8mb4', env('DB_HOST', 'db'), env('DB_PORT', '3306'), env('DB_NAME', 'TEST_DB'));
        $pdo = new PDO($dsn, env('DB_USER', 'exp'), env('DB_PASSWORD'), [
            PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION,
            PDO::ATTR_DEFAULT_FETCH_MODE => PDO::FETCH_ASSOC,
            PDO::ATTR_EMULATE_PREPARES => false,
        ]);
    }
    return $pdo;
}

function redis_conn(): Redis
{
    $r = new Redis();
    $r->connect(env('REDIS_HOST', 'redis'), (int) env('REDIS_PORT', '6379'), 2.0);
    return $r;
}

function json_out(int $code, array $body): never
{
    http_response_code($code);
    header('Content-Type: application/json');
    echo json_encode($body);
    exit;
}

function log_event(?string $runId, ?int $obsId, string $kind, ?string $detail = null): void
{
    try {
        db()->prepare('INSERT INTO exp_event (run_id, observation_id, kind, detail) VALUES (?, ?, ?, ?)')
            ->execute([$runId, $obsId, $kind, $detail === null ? null : substr($detail, 0, 2000)]);
    } catch (Throwable $e) {
        error_log("exp_event write failed ($kind): " . $e->getMessage());
    }
}

/** Validates the request body; answers 400 on anything malformed. */
function read_request(): array
{
    $b = json_decode((string) file_get_contents('php://input'), true);
    $ts = '/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d{1,6})?$/';
    if (!is_array($b)
        || !is_string($b['run_id'] ?? null) || !preg_match('/^[A-Za-z0-9._-]{1,80}$/', $b['run_id'])
        || !is_string($b['device_id'] ?? null) || !preg_match('/^[A-Za-z0-9._-]{1,40}$/', $b['device_id'])
        || !is_int($b['seq'] ?? null)
        || !is_string($b['observed_at'] ?? null) || !preg_match($ts, $b['observed_at'])
        || !is_string($b['client_sent_at'] ?? null) || !preg_match($ts, $b['client_sent_at'])
        || !is_array($b['readings'] ?? null) || $b['readings'] === []) {
        json_out(400, ['error' => 'invalid observation']);
    }
    foreach ($b['readings'] as $k => $v) {
        if (!is_string($k) || !(is_int($v) || is_float($v))) json_out(400, ['error' => "invalid reading $k"]);
    }
    return $b;
}

function insert_observation(PDO $db, array $o): int
{
    $db->prepare('INSERT INTO exp_observation (run_id, device_id, seq, is_seed, observed_at, payload, client_sent_at) VALUES (?, ?, ?, 0, ?, ?, ?)')
        ->execute([$o['run_id'], $o['device_id'], $o['seq'], $o['observed_at'], json_encode($o['readings']), $o['client_sent_at']]);
    return (int) $db->lastInsertId();
}

function now6(): string
{
    return (new DateTimeImmutable('now', new DateTimeZone('UTC')))->format('Y-m-d H:i:s.u');
}

/**
 * The chart builder (synthetic, deterministic). For one observation it reads the device's chart window
 * (the CHART_WINDOW most recent seed readings, 24 h at 5-minute steps by default) plus the new reading,
 * and builds what a sensor chart needs for every metric: the full series, a 3-point moving average,
 * hourly min/mean/max and the window statistics with a z-score of the newest value. The result is
 * serialised canonically and hashed, so the same input gives the same hash on every path. It is stored
 * once per observation (a repeat only increments duplicate_attempts).
 *
 * @return array{points:int, bytes:int, sha:string, duplicate:bool}
 */
function build_chart(PDO $db, int $obsId, string $path, string $worker): array
{
    $started = now6();
    $st = $db->prepare('SELECT run_id, device_id, observed_at, payload FROM exp_observation WHERE id = ?');
    $st->execute([$obsId]);
    $obs = $st->fetch();
    if (!$obs) throw new RuntimeException("observation $obsId not found");

    $w = $db->prepare('SELECT observed_at, payload FROM exp_observation
                        WHERE run_id = ? AND device_id = ? AND is_seed = 1 ORDER BY observed_at DESC LIMIT ' . (int) env('CHART_WINDOW', '288'));
    $w->execute([$obs['run_id'], $obs['device_id']]);
    $rows = array_reverse($w->fetchAll());
    $rows[] = ['observed_at' => $obs['observed_at'], 'payload' => $obs['payload']];

    $series = [];
    foreach ($rows as $r) {
        $t = substr((string) $r['observed_at'], 0, 19);
        foreach (json_decode((string) $r['payload'], true) as $k => $v) $series[$k][] = [$t, (float) $v];
    }
    ksort($series);
    $out = ['device' => $obs['device_id'], 'observed_at' => substr((string) $obs['observed_at'], 0, 19), 'metrics' => []];
    $points = 0;
    foreach ($series as $metric => $pts) {
        $vals = array_column($pts, 1);
        $n = count($vals);
        $points += $n;
        $ma = [];
        for ($i = 0; $i < $n; $i++) {
            $lo = max(0, $i - 2);
            $ma[] = round(array_sum(array_slice($vals, $lo, $i - $lo + 1)) / ($i - $lo + 1), 4);
        }
        $hours = [];
        foreach ($pts as [$t, $v]) $hours[substr($t, 0, 13)][] = $v;
        $hourly = [];
        foreach ($hours as $h => $hv) $hourly[] = [$h, round(min($hv), 4), round(array_sum($hv) / count($hv), 4), round(max($hv), 4)];
        $mean = array_sum($vals) / $n;
        $sd = sqrt(array_sum(array_map(fn($v) => ($v - $mean) ** 2, $vals)) / max(1, $n - 1));
        $out['metrics'][$metric] = [
            'series' => array_map(fn($p) => [$p[0], round($p[1], 4)], $pts),
            'moving_avg_3' => $ma,
            'hourly_min_mean_max' => $hourly,
            'window' => ['n' => $n, 'min' => round(min($vals), 4), 'mean' => round($mean, 4), 'max' => round(max($vals), 4),
                         'sd' => round($sd, 4), 'z_latest' => $sd > 0 ? round(($vals[$n - 1] - $mean) / $sd, 4) : 0.0],
        ];
    }
    $json = json_encode($out, JSON_PRESERVE_ZERO_FRACTION | JSON_UNESCAPED_SLASHES);
    $sha = hash('sha256', $json);

    $ins = $db->prepare('INSERT INTO exp_chart_output (observation_id, run_id, path, worker, started_at, points, bytes, series_sha256)
                         VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON DUPLICATE KEY UPDATE duplicate_attempts = duplicate_attempts + 1');
    $ins->execute([$obsId, $obs['run_id'], $path, $worker, $started, $points, strlen($json), $sha]);
    return ['points' => $points, 'bytes' => strlen($json), 'sha' => $sha, 'duplicate' => $ins->rowCount() === 2];
}
