import argparse
import csv
import json
import math
from pathlib import Path
from collections import Counter
from datetime import datetime


def rows(path):
    with path.open(encoding='utf-8-sig', newline='') as f:
        return list(csv.DictReader(f))


def timestamp(value):
    return datetime.fromisoformat(value.replace('Z', '+00:00'))


def validate(path):
    m = json.loads((path / 'metadata.json').read_text(encoding='utf-8-sig'))
    cfg = m['config']
    req = rows(path / 'requests.csv')
    servers = rows(path / 'server_metrics.csv')
    bal = rows(path / 'balancer_metrics.csv')
    errors = []
    def check(condition, message):
        if not condition:
            errors.append(message)
    check(m['status'] == 'completed', 'run not completed')
    check(bool(req), 'no requests')
    check(len({r['request_id'] for r in req}) == len(req), 'duplicate request IDs')
    ids = {b['id'] for b in cfg['backends']}
    check(all(r['algorithm'] == m['algorithm'] and r['run_id'] == m['run_id'] for r in req), 'request identity mismatch')
    check(all(r['phase'] in ('warmup', 'measurement') for r in req), 'invalid phase')
    for r in req:
        if r['started_at']:
            times = [timestamp(r[k]) for k in ('scheduled_at','started_at','finished_at')]
            check(times == sorted(times), 'invalid timestamp order: '+r['request_id'])
            check(abs(float(r['latency_ms'])-(times[2]-times[0]).total_seconds()*1000) < .02, 'latency mismatch: '+r['request_id'])
        if r['success'] == 'true':
            check(r['backend_id'] in ids and r['status_code']=='200' and not r['error_type'], 'invalid success: '+r['request_id'])
            check(all(math.isfinite(float(r[k])) and float(r[k])>=0 for k in ('latency_ms','queue_time_ms','service_time_ms')), 'invalid timing')
    last = {}
    for r in bal:
        key = r['backend_id']
        a,f,i = (int(r[k]) for k in ('assigned_total','finished_total','in_flight'))
        check(a-f==i and i>=0, 'balancer counter mismatch')
        if key in last:
            check(a>=int(last[key]['assigned_total']) and f>=int(last[key]['finished_total']), 'counter decreased')
        last[key]=r
    check(set(last)==ids, 'missing balancer samples')
    check(all(int(r['in_flight'])==0 for r in last.values()), 'final in-flight nonzero')
    check({r['backend_id'] for r in servers}==ids, 'missing server samples')
    limits={b['id']:b for b in cfg['backends']}
    for r in servers:
        b=limits[r['backend_id']]
        check(0<=int(r['busy_workers'])<=b['workers'] and 0<=int(r['queue_length'])<=b['queue_capacity'], 'server capacity exceeded')
    measured=[r for r in req if r['phase']=='measurement']
    check(bool(measured), 'no measurement requests')
    print(path.name, 'requests:',len(req), 'measurement:',len(measured), 'errors:',dict(Counter(r['error_type'] for r in measured if r['success']!='true')))
    for e in errors[:20]: print('  FAIL:',e)
    return not errors


def main():
    p=argparse.ArgumentParser(); p.add_argument('directory',type=Path); a=p.parse_args()
    paths=sorted(x.parent for x in a.directory.rglob('metadata.json'))
    if not paths: p.error('no metadata.json found')
    results=[validate(x) for x in paths]
    print(f'{sum(results)}/{len(results)} runs passed')
    return 0 if all(results) else 1


if __name__=='__main__':
    raise SystemExit(main())
