"""Run inside dashboard container against the actual Compose services."""
import argparse
import json
import time
from datetime import datetime, timezone
from urllib.request import urlopen
import psycopg


def snapshot():
    with psycopg.connect(connect_timeout=5) as conn, conn.cursor() as cur:
        cur.execute('''SELECT
            (SELECT count(*) FROM market_trades),
            (SELECT count(*) FROM market_analytics),
            (SELECT count(*) FROM market_analytics WHERE is_anomaly),
            (SELECT extract(epoch FROM now()-max(ingested_at)) FROM market_trades),
            (SELECT extract(epoch FROM now()-max(processed_at)) FROM market_analytics),
            (SELECT avg(extract(epoch FROM ingested_at-event_time)) FROM market_trades WHERE event_time > now()-interval '5 minutes'),
            (SELECT count(*) FROM market_analytics WHERE z_score IS NOT NULL)''')
        raw, derived, alerts, raw_age, derived_age, latency, scores = cur.fetchone()
        cur.execute('''SELECT count(*) FROM market_trades t JOIN market_analytics a USING(event_id)
                       WHERE t.symbol <> a.symbol OR t.price <> a.price OR t.event_time <> a.event_time''')
        mismatches = cur.fetchone()[0]
    with urlopen('http://localhost:8501/_stcore/health', timeout=5) as response:
        health = response.status == 200 and response.read().strip() == b'ok'
    return dict(time=datetime.now(timezone.utc).isoformat(), raw=raw, derived=derived,
                alerts=alerts, raw_age=float(raw_age) if raw_age is not None else None,
                derived_age=float(derived_age) if derived_age is not None else None,
                mean_latency=float(latency) if latency is not None else None,
                scored_events=scores, mismatches=mismatches, dashboard_healthy=health)


def ready(s):
    return (s['raw'] > 0 and s['derived'] > 0 and s['dashboard_healthy'] and
            s['raw_age'] is not None and s['raw_age'] < 10 and
            s['derived_age'] is not None and s['derived_age'] < 10 and not s['mismatches'])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--seconds', type=int, default=300)
    args = parser.parse_args()
    if args.seconds < 10:
        parser.error('Use at least 10 seconds.')
    start = None
    for _ in range(90):
        try:
            s = snapshot()
            if ready(s):
                start = s
                break
        except (OSError, psycopg.Error):
            pass
        time.sleep(2)
    if start is None:
        raise SystemExit('Pipeline never became ready. Inspect Compose logs.')
    print('START', json.dumps(start), flush=True)
    previous = start
    deadline = time.monotonic() + args.seconds
    while time.monotonic() < deadline:
        time.sleep(min(10, max(0, deadline-time.monotonic())))
        current = snapshot()
        print('SAMPLE', json.dumps(current), flush=True)
        if not ready(current):
            raise SystemExit('FAIL: service stale, unhealthy, or data inconsistent')
        if current['raw'] <= previous['raw'] or current['derived'] <= previous['derived']:
            # The final fractional interval may be shorter than the event interval.
            if time.monotonic() < deadline:
                raise SystemExit('FAIL: event counts did not grow between samples')
        previous = current
    if previous['raw'] <= start['raw'] or previous['derived'] <= start['derived']:
        raise SystemExit('FAIL: no net growth')
    print('PASS', json.dumps({'duration_seconds': args.seconds, 'new_raw': previous['raw']-start['raw'],
                              'new_derived': previous['derived']-start['derived'], 'end': previous}), flush=True)

if __name__ == '__main__':
    main()
