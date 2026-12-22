"""Offline, fail-closed checks for the four additional v1 lab fixtures."""
import json
import math
import statistics
from datetime import datetime
from pathlib import Path

import t11_verdict

ARCHIVE = Path(__file__).resolve().parents[1] / 'experiments'
BATCH = ARCHIVE / 'five' / '2026-12-22'


def require(condition, message):
    if not condition:
        raise ValueError(message)


def stamp(t):
    return datetime.fromisoformat(t).timestamp()


def network(d, pod, duration, port_key, port, delay=0):
    exp, = d['fault']['spec']['experiments']
    status, = d['operator']['expStatuses']
    hit, = status['resStatuses']
    match = {m['name']: m['value'] for m in exp['matchers']}
    require(d['operator']['phase'] == 'Running' and status['success'] and hit['success']
            and hit['identifier'].split('/')[2] == pod and match['names'] == [pod]
            and match['namespace'] == ['oop-t11'] and match[port_key] == [str(port)]
            and exp['target'] == 'network' and exp['scope'] == 'pod'
            and exp['action'] == ('delay' if delay else 'loss'), 'wrong network target')
    require(duration <= d['elapsed'] <= duration + 5, 'challenge duration')
    for phase in ('tcBefore', 'tcAfter'):
        require('netem' not in d[phase]['qdisc'] and not d[phase]['filters'], 'leftover tc rules')
    for phase in ('tcInjected', 'tcEnd'):
        state = d[phase]
        require('netem' in state['qdisc'] and state['filters'], 'missing netem/filter')
        if delay:
            require(match['time'] == [str(delay)] and f'delay {delay}ms' in state['qdisc'], 'wrong delay')
        else:
            require(match['percent'] == ['100'] and 'loss 100%' in state['qdisc'], 'wrong loss')
    if not delay:
        require(d['tcEnd']['drops'] > 0, 'no packets dropped')


def t10(d):
    rows = d['messages']
    require(d['topic'] == d['name'] and d['partition'] == 0 and d['group'] == 'accounting'
            and d['groupState'] == 'Stable' and d['topicDeleted'] and d['removed'] == 'DELETE 11',
            'topic, group or cleanup')
    require(d['end'] == len(rows) == len(d['scan']) == 11 and len({m['orderId'] for m in rows}) == 11
            and [m['phase'] for m in rows] == ['baseline', 'challenge'] * 5 + ['recovery'],
            'incomplete workload or duplicate keys')
    replayed = duplicates = 0
    for i, (m, record) in enumerate(zip(rows, d['scan'])):
        require(i == m['offset'] == record['offset'] and m['orderId'] == record['orderId']
                and m['sha256'] == record['sha256'] and m['committed'] == i + 1
                and m['first'] == [1, 1, 1], 'Kafka position, payload or initial write')
        if m['phase'] != 'challenge':
            require(m['final'] == [1, 1, 1], 'invalid control')
            continue
        if m['committedAfterWrite'] == i + 1:
            continue
        a, b = m['before'], m['after']
        before, = m['receivedBefore']
        after, = m['receivedAfter']
        require(m['committedAfterWrite'] == m['committedAtStop'] == i
                and a['uid'] == b['uid'] == d['pods'][a['name']]['uid']
                and a['container'] != b['container'] and a['restarts'] + 1 == b['restarts']
                and stamp(before) <= stamp(m['writtenAt']) <= stamp(m['stoppedAt']) < stamp(after)
                <= stamp(m['observedAt']), 'unconfirmed redelivery')
        replayed += 1
        if max(m['final']) > 1:
            duplicates += 1
        else:
            skip, = m['skipped']
            require(stamp(after) <= stamp(skip) and m['final'] == [1, 1, 1], 'missing duplicate guard')
    return dict(verdict='PRESENT' if duplicates else 'PROTECTED' if replayed else 'NOT_TRIGGERED',
                attempts=5, redelivered=replayed, duplicateOrders=duplicates, controls=6)


def t13(d):
    require(len(set(d['targets'])) == 3 and set(d['targets']) == set(d['pods'])
            and d['delayMs'] == 140 and d['timeoutMs'] == 200 and d['settleSeconds'] == 60, 'LB fixture')
    network(d, d['targets'][0], 300, 'remote-port', d['ports'][0], 140)
    for key, n in [('baseline', 15), ('during', 300), ('recovery', 15)]:
        rows = d[key]
        require(len(rows) == n and all(abs(r['t'] - i) < 1 and len(r['ms']) == 3 and
                r['ready'] == [True] * 3 and all(0 < x < 200 for x in r['ms']) for i, r in enumerate(rows)),
                'incomplete round, failed readiness or timeout')

    def summary(rows):
        all_ms = sorted(x for row in rows for x in row['ms'])
        return dict(requests=len(all_ms), targetShare=round(len(rows) / len(all_ms), 4),
                    mediansMs=[round(statistics.median(row['ms'][i] for row in rows), 3) for i in range(3)],
                    p99Ms=all_ms[math.ceil(.99 * len(all_ms)) - 1])

    base, recovery = summary(d['baseline']), summary(d['recovery'])
    windows = [summary(d['during'][i:i + 60]) for i in range(0, 300, 60)]
    require(max(base['p99Ms'], recovery['p99Ms']) < 70, 'unhealthy controls')
    require(all(w['mediansMs'][0] >= 100 and max(w['mediansMs'][1:]) < 50 for w in windows),
            'slow node not isolated')
    sustained = all(abs(w['targetShare'] - base['targetShare']) <= .05
                    and w['p99Ms'] >= max(100, windows[0]['p99Ms'] * .8) for w in windows[1:])
    return dict(verdict='PRESENT' if sustained else 'INCONCLUSIVE', baseline=base,
                minuteWindows=windows, late=summary(d['during'][60:]), recovery=recovery)


def t12(d):
    network(d, d['dependency'], 9, 'local-port', 8090)
    dependency = d['pods'][d['dependency']]['ip']
    groups = d['groups']
    require(len(groups['external']) == len(groups['local']) == 2
            and len(set(groups['external'] + groups['local'])) == 4, 'replica count')
    require(d['probes']['external']['readinessProbe'] == d['probes']['local']['readinessProbe']
            and d['probes']['external']['readinessProbe']['initialDelaySeconds'] == 18, 'readiness mismatch')
    restarts = {}
    for group, target in [('external', dict(host=dependency, port=8090)), ('local', dict(port=50050))]:
        probe = d['probes'][group]['livenessProbe']
        require(probe['tcpSocket'] == target and probe['periodSeconds'] == 3
                and probe['failureThreshold'] == 2 and probe['timeoutSeconds'] == 1, 'probe mismatch')
        restarts[group] = 0
        for name in groups[group]:
            first, last = d['pods'][name], d['final'][name]
            require(first['uid'] == last['uid'] and first['restarts'] == 0, 'replacement pod')
            restarts[group] += last['restarts']
            events = [e for e in d['events'] if e['name'] == name and e['uid'] == first['uid']
                      and 'liveness probe' in e['message'].lower()]
            if group == 'local':
                require(not events and last['restarts'] == 0, 'control restarted')
                continue
            require(any(e['reason'] == 'Unhealthy' and dependency + ':8090' in e['message']
                        and e['count'] >= 2 for e in events)
                    and any(e['reason'] == 'Killing' and stamp(d['requestedAt']) <= stamp(e['last'])
                            <= stamp(d['releaseAt']) for e in events), 'missing liveness evidence')
            require(last['restarts'] > 0 and any(
                stamp(d['injectedAt']) <= stamp(h['at']) <= stamp(d['releaseAt'])
                and h['pods'][name]['uid'] == first['uid'] and h['pods'][name]['restarts'] > 0
                for h in d['history']), 'no restart during fault')
    samples = d['samples']
    ts = [stamp(s['at']) for s in samples]
    require(d['period'] == .5 and all(.35 <= b - a <= .65 for a, b in zip(ts, ts[1:])),
            'monitor gap')
    outage = {}
    for k in ['quote', 'external', 'local']:
        failed = [i for i, s in enumerate(samples) if s[k] is False]
        lo, hi = min(failed), max(failed)
        require(lo >= 8 and hi < len(samples) - 8 and len(failed) == hi - lo + 1
                and stamp(d['requestedAt']) <= ts[lo] <= stamp(d['releaseAt'])
                and all(isinstance(s[k], bool) for s in samples), 'outage not bounded')
        outage[k] = round(ts[hi + 1] - ts[lo], 3)
    require(outage['quote'] >= 9 and abs(outage['local'] - outage['quote']) <= 1, 'bad control outage')
    longer = outage['external'] > 1.5 * outage['quote']
    return dict(verdict='PRESENT' if longer else 'INCONCLUSIVE', restarts=restarts,
                outageSeconds=outage, injectedSeconds=d['elapsed'], drops=d['tcEnd']['drops'],
                localControl='NO_RESTART')


def t03(d):
    pod, = d['pods']
    network(d, pod, 120, 'remote-port', d['port'], 200)
    require((d['callerMs'], d['calleeMs'], d['attempts'], d['delayMs']) == (100, 300, 1, 200),
            'timeout budget')
    occupancy, late = {}, []
    require(len(d['rows']) == 280, 'incomplete workload')
    for phase, expected in [('baseline', 20), ('during', 240), ('recovery', 20)]:
        stats = d['occupancy'][phase]
        require(0 <= stats['busy'] <= stats['samples'] and stats['samples'] > expected * 50, 'sampling')
        occupancy[phase] = round(stats['busy'] / stats['samples'] * 100, 3)
        rows = [(k, v) for k, v in d['rows'].items() if v['phase'] == phase]
        require(len(rows) == expected, 'phase coverage')
        for i, (trace, row) in enumerate(rows):
            require(trace == row['calleeTrace'] and len(trace) == 32 and row['quoteOk']
                    and row['port'] == d['port'] and abs(row['t'] - i * .5) < .25
                    and row['startedNs'] <= row['enteredNs'] <= row['outboundNs'] < row['completedNs'],
                    'trace join, payload or clock')
            if phase == 'during' and 'timeoutNs' in row:
                require(row['outboundNs'] < row['timeoutNs'] <= row['closedNs'] < row['completedNs']
                        and row['peerClosed'] and row['timeoutNs'] - row['startedNs'] >= 95e6,
                        'missing sequence timeout -> disconnect -> success')
                late.append((row['completedNs'] - row['timeoutNs']) / 1e6)
            else:
                require(row['success'] and not row['peerClosed'] and 'timeoutNs' not in row,
                        'invalid control')
    if not late:
        return dict(verdict='NOT_TRIGGERED', busyPercent=occupancy)
    require(occupancy['during'] > max(occupancy['baseline'], occupancy['recovery']), 'worker occupancy')
    return dict(verdict='PRESENT', lateCompletions=len(late), requests=240,
                medianAfterTimeoutMs=round(statistics.median(late), 3), busyPercent=occupancy)


CHECKS = {'T03': t03, 'T10': t10, 'T12': t12, 'T13': t13}


def evaluate(d):
    try:
        require(d['cleaned'] is True and 'error' not in d and d['namespace'] == 'oop-t11',
                'failed run or incomplete cleanup')
        return CHECKS[d['case']](d)
    except (ValueError, KeyError, TypeError, AttributeError, IndexError) as error:
        return dict(verdict='INCONCLUSIVE', reason=str(error))


def load(path):
    return json.loads(path.read_text(encoding='utf-8'))


def report():
    runs = {m: load(ARCHIVE / 't11' / '2026-12-21' / (m + '-evidence.json'))
            for m in ('short', 'long', 'repair')}
    results = {key: evaluate(load(BATCH / (key.lower() + '.json'))) for key in CHECKS}
    results['T11'] = {key: t11_verdict.evaluate(d)['verdict'] for key, d in runs.items()}
    results['T11']['comparison'] = t11_verdict.compare(runs['long'], runs['repair'])
    return dict(sorted(results.items()))


if __name__ == '__main__':
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('evidence', nargs='?', type=Path, help='Single T03/T10/T12/T13 evidence file')
    args = parser.parse_args()
    result = evaluate(load(args.evidence)) if args.evidence else report()
    output = json.dumps(result, indent=2)
    print(output)
    raise SystemExit(int('INCONCLUSIVE' in output or 'NOT_COMPARABLE' in output))
