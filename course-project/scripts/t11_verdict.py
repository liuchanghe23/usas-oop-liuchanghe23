"""Offline T11 oracle for the three single-request cold checkout probes. No cluster access."""
import argparse
import ipaddress
import json
import re
from datetime import datetime
from pathlib import Path

STOCK = '38b080e2d608bd2ef5bf9423a6da20bc767e75ae096617109fe2b11f15a161b8'
FIXED = '283ddb9994c0ba931ea90a855559329fc03f32a7bd13b9db40f69f3f1c78382d'


def check(condition, reason):
    if not condition:
        raise ValueError(reason)


def ns(value):
    return int(datetime.fromisoformat(value).timestamp() * 1e9)


def unique(items, reason):
    values = list(items)
    check(len(values) == 1, reason)
    return values[0]


def environment(d):
    check(d['templateId'] == 'DT-DUALWRITE-LOST-001' and d['mode'] in ('short', 'long', 'repair'), 'scope')
    check('error' not in d and d['cleanupStatus'] == 'RESTORED' and d['probesRemoved'], 'incomplete cleanup')
    check(d['apps'] == d['appsAfter'] and d['probes'] == d['probesAfter'], 'changed pods')
    check(len(d['probes']) == 3 and len({p['ip'] for p in d['probes'].values()}) == 3, 'pod isolation')
    expected = FIXED if d['mode'] == 'repair' else STOCK
    check(d['executableSha256'] == {t: expected for t in d['probes']}, 'unknown checkout executable')
    check(d['operator']['phase'] == 'Running', 'operator phase')
    experiment, = d['operator']['expStatuses']
    hits = experiment['resStatuses']
    check(experiment['success'] and len(hits) == 3 and
          {r['identifier'].split('/')[2] for r in hits if r['success']} == set(d['probes']), 'operator targets')
    spec, = d['fault']['spec']['experiments']
    m = {x['name']: x['value'] for x in spec['matchers']}
    check((spec['scope'], spec['target'], spec['action']) == ('pod', 'network', 'loss')
          and set(m['names']) == set(d['probes']) and m['namespace'] == ['oop-t11']
          and m['remote-port'] == ['9092'] and m['percent'] == ['100']
          and m['destination-ip'] == [d['services']['kafka'], d['apps']['kafka']['ip']], 'fault scope')
    check(d['created']['bladeName'] == d['name'] == d['fault']['metadata']['name'] and
          ns(d['injectedAt']) < ns(d['releaseAt']) < ns(d['restoredAt']), 'invalid fault identity or times')
    for target in d['probes']:
        for state in ('tcBefore', 'tcAfter'):
            tc = d[state][target]
            check(not tc['filters'] and 'netem' not in tc['qdisc'], 'dirty interface')
        end = d['tcEnd'][target]
        check('loss 100%' in end['qdisc'] and '00002384/0000ffff' in end['filters']
              and all(ipaddress.ip_address(ip).packed.hex() + '/ffffffff' in end['filters']
                      for ip in m['destination-ip'])
              and re.search(r'qdisc netem [^\n]+\n[^\n]*dropped ' + str(end['drops']) + ',', end['qdisc'])
              and end['drops'] > d['tcInjected'][target]['drops'], 'ineffective loss')
    check(ns(d['final']['at']) - ns(d['restoredAt']) >= 45e9, 'short recovery observation')
    previous = []
    for key in ('before', 'after', 'final'):
        scan = d[key]['broker']
        records = scan['records']
        check(scan['topic'] == 'orders' and scan['partition'] == 0 and scan['begin'] == 0 and
              [r['offset'] for r in records] == list(range(scan['end'])) and
              records[:len(previous)] == previous, 'incomplete Kafka snapshot')
        previous = records
    end = d['final']['broker']['end']
    check(re.search(rf'(?m)^accounting\s+orders\s+0\s+{end}\s+{end}\s+0\s+\S+', d['group']), 'consumer lag')
    check(len(d['orders']) == 9 and len({o['traceId'] for o in d['orders']}) == 9, 'request population')
    check(len(d['payments']) == 9 and {p['traceId'] for p in d['payments']} ==
          {o['traceId'] for o in d['orders']} and len({p['transactionId'] for p in d['payments']}) == 9,
          'missing or duplicated payments')
    for phase, key in [('baseline', 'before'), ('control', 'final')]:
        orders = [o for o in d['orders'] if o['phase'] == phase]
        check(len(orders) == 3 and len({o['responseId'] for o in orders}) == 3, phase)
        if phase == 'control':
            check({o['podIp'] for o in orders} == {p['ip'] for p in d['probes'].values()}, 'control coverage')
        for o in orders:
            rec = unique((r for r in d[key]['broker']['records'] if r['orderId'] == o['responseId']), phase)
            check(rec['traceId'] == o['traceId'] and rec['trackingId'] == o['responseTrackingId']
                  and o['responseId'] in d[key]['database'], phase + ' delivery')
            if phase == 'control':
                check(ns(o['startedAt']) >= ns(d['restoredAt']), 'early control')


def inspect_order(d, name, pod):
    ip = pod['ip']
    item = unique((o for o in d['orders'] if o['phase'] == 'fault' and o['podIp'] == ip), 'request per pod')
    trace = item['traceId']
    events = [e for e in d['events'] if e['podIp'] == ip]
    left, right = ns(d['injectedAt']), ns(d['releaseAt'])
    spans = [e for e in events if e.get('traceId') == trace and 'span' in e]
    order = unique((s for s in spans if 'orderId' in s), 'missing order span')
    publish = unique((s for s in spans if s['span'] == 'orders publish'), 'missing producer span')
    check(publish['parentId'] == order['spanId'] and left < publish['startNs'] < right, 'publication timing')
    check([e['traceId'] for e in events if e.get('span') == 'orders publish'
           and left < e['startNs'] < right] == [trace], 'ambiguous producer')
    payment = unique((p for p in d['payments'] if p['traceId'] == trace), 'payment coverage')
    check(order['transactionIds'] == [payment['transactionId']] and
          left < payment['atMs'] * 1e6 <= publish['startNs'], 'payment link')
    oid = order['orderId']
    check(oid not in d['before']['database'] and item.get('responseId', oid) == oid, 'order identity')
    messages = [e for e in events if 'message' in e and publish['startNs'] <= e['atNs'] <= right]
    failures = [e for e in messages if e['message'].startswith('Failed to write message:')]
    check(len(failures) <= 1, 'ambiguous failure')
    if failures:
        check('topic orders' in failures[0]['message'] and 'i/o timeout' in failures[0]['message'] and
              any(e['message'].startswith('Failed retrying batch for orders-0') and
                  e['atNs'] <= failures[0]['atNs'] for e in messages), 'missing terminal network evidence')
    records = [r for r in d['final']['broker']['records'] if r['orderId'] == oid or r['traceId'] == trace]
    check(len(records) <= 1, 'duplicate broker record')
    if records:
        r = records[0]
        check(r['orderId'] == oid and r['trackingId'] == order['trackingId'] and
              r['traceId'] == trace and r['producerSpanId'] == publish['spanId']
              and r['offset'] >= d['before']['broker']['end'], 'broker identity')
    delivered = oid in d['final']['database']
    check(bool(records) == delivered, 'broker/database mismatch')
    protected = False
    if d['mode'] == 'repair' and records:
        persisted = [e['atNs'] for e in messages if e['message'] == 'T11 persisted ' + oid]
        acked = [e['atNs'] for e in events if e.get('message') == f"T11 acked {oid} 0 {r['offset']}"]
        protected = (d['pendingAtRelease'][name] == [oid + '.pending'] and not d['pendingAtEnd'][name]
                     and len(persisted) == len(acked) == 1 and persisted[0] <= right < acked[0])
    if failures and not delivered and d['mode'] == 'long':
        verdict = 'PRESENT'
    elif failures and delivered and protected:
        verdict = 'PROTECTED'
    elif (not failures and delivered and publish['success'] is True and d['mode'] == 'short'
          and item.get('responseId') == oid and item.get('responseTrackingId') == order['trackingId']):
        verdict = 'NOT_TRIGGERED'
    else:
        verdict = 'INCONCLUSIVE'
    return dict(orderId=oid, traceId=trace, transactionId=payment['transactionId'], probe=name,
                clientTimedOut='DeadlineExceeded' in item.get('rpcError', ''), dropped=d['tcEnd'][name]['drops'],
                terminalFailure=bool(failures), terminalSeconds=round(
                    (failures[0]['atNs'] - publish['startNs']) / 1e9, 3) if failures else None,
                kafkaOffset=records[0]['offset'] if records else None, inAccounting=delivered,
                retryConfirmed=protected, verdict=verdict)


def evaluate(data):
    try:
        environment(data)
        rows = [inspect_order(data, t, p) for t, p in data['probes'].items()]
        check(len({r['orderId'] for r in rows}) == 3, 'duplicate order identity')
        verdicts = {r['verdict'] for r in rows}
        return dict(mode=data['mode'], verdict=rows[0]['verdict'] if len(verdicts) == 1 else 'INCONCLUSIVE',
                    elapsedSeconds=data['elapsedSeconds'], recoverySeconds=data['recoverySeconds'],
                    cleanupStatus=data['cleanupStatus'], baselineDelivered=3, controlsDelivered=3, orders=rows)
    except (ValueError, KeyError, IndexError, TypeError, AttributeError) as exc:
        return dict(verdict='INCONCLUSIVE', reason=str(exc))


def compare(original, repaired):
    before, after = evaluate(original), evaluate(repaired)
    if before['verdict'] != 'PRESENT' or after['verdict'] != 'PROTECTED':
        return 'NOT_COMPARABLE'
    if (original['apps'] != repaired['apps'] or original['services'] != repaired['services']
            or original['limitSeconds'] != repaired['limitSeconds']
            or original['recoverySeconds'] != repaired['recoverySeconds']
            or abs(original['elapsedSeconds'] - repaired['elapsedSeconds']) > 5):
        return 'NOT_COMPARABLE'
    return 'REPAIR_SUPPORTED'


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('evidence', type=Path)
    parser.add_argument('--repair', type=Path, help='Comparable repaired run for a long stock run')
    args = parser.parse_args()
    original = json.loads(args.evidence.read_text())
    result = evaluate(original)
    if args.repair:
        result['comparison'] = compare(original, json.loads(args.repair.read_text()))
    print(json.dumps(result, indent=2))
    raise SystemExit(1 if result['verdict'] == 'INCONCLUSIVE' or result.get('comparison') == 'NOT_COMPARABLE' else 0)
