"""Run a cold-connection T11 challenge in the isolated oop-t11 lab. See docs/T11验证.md."""
import argparse
import json
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import t11_lab as lab
from t11_observe import broker_snapshot, observe


def run(mode):
    limit = {'short': 6, 'long': 360, 'repair': 360}[mode]
    repaired = mode == 'repair'
    name = 't11-' + uuid.uuid4().hex[:10]
    folder = lab.ROOT / 'runs' / (datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '-' + mode)
    folder.mkdir(parents=True)
    print(folder, flush=True)
    events, temporary = [], []
    data = dict(templateId='DT-DUALWRITE-LOST-001', name=name, mode=mode, limitSeconds=limit,
                startedAt=lab.now(), cleanupStatus='NOT_STARTED', recoverySeconds=45, events=events, orders=[])

    def record(**updates):
        data.update(updates)
        tmp = folder / 'evidence.tmp'
        tmp.write_text(json.dumps(data, indent=2) + '\n')
        tmp.replace(folder / 'evidence.json')

    def healthy():
        pods = lab.get('pods', '-l', 'app')['items']
        return {p['metadata']['labels']['app']: lab.identity(p) for p in pods}

    def sample():
        return dict(at=lab.now(), broker=broker_snapshot(services['kafka']),
                    database=lab.database(), sampledAt=lab.now())

    def check_controls(orders, snap):
        for item in orders:
            oid = item.get('responseId')
            match = [m for m in snap['broker']['records'] if m['orderId'] == oid]
            lab.require(oid in snap['database'] and len(match) == 1 and
                        match[0]['traceId'] == item['traceId'] and
                        match[0]['trackingId'] == item['responseTrackingId'], 'Failed control ' + str(item))

    def networks():
        return {key: lab.tc(pid) for key, pid in pids.items()}

    node, = lab.get('nodes')['items']
    lab.require(node['metadata']['name'] == lab.NS and not lab.get('chaosblades')['items'],
                'Expected the isolated oop-t11 node with no outstanding fault')
    services = {s['metadata']['name']: s['spec']['clusterIP'] for s in lab.get('svc')['items']}
    apps = healthy()
    lab.require(len(apps) == 13 and apps['checkout']['image'] == lab.CHECKOUT, 'Unexpected lab')
    record(apps=apps, services=services, node=node['status']['nodeInfo']['kubeletVersion'])
    if repaired:
        record(build=json.loads((lab.REPAIR / 'build.json').read_text()))
    baseline = [lab.order(services['cart'], services['checkout'], 'baseline') for _ in range(3)]
    data['orders'].extend(baseline)
    time.sleep(4)
    record(before=sample())
    check_controls(baseline, data['before'])
    print('3/3 baseline on Kafka and in accounting', flush=True)
    gateway = json.loads(lab.cmd('ip', '-4', '-j', 'address', 'show', 'cni0'))[0]['addr_info'][0]['local']
    try:
        with observe(gateway, events) as endpoint:
            for i in range(3):
                target = name + '-' + str(i)
                lab.kube('create', '-f', '-', data=json.dumps(lab.checkout_spec(target, endpoint, repaired)))
                temporary.append(target)
            for target in temporary:
                lab.kube('wait', '--for=condition=Ready', 'pod/' + target, '--timeout=45s', timeout=50)
            probes = {t: lab.identity(lab.get('pod', t)) for t in temporary}
            pids = {t: lab.pid_for(p) for t, p in probes.items()}
            hashes = {t: lab.cmd('sha256sum', '/proc/' + pid + '/exe').split()[0] for t, pid in pids.items()}
            record(probes=probes, executableSha256=hashes, tcBefore=networks())
            expected = data['build']['repaired'] if repaired else '38b080e2d608bd2ef5bf9423a6da20bc767e75ae096617109fe2b11f15a161b8'
            lab.require(set(hashes.values()) == {expected}, 'Unexpected checkout executable')
            lab.require(all(lab.clean(v) for v in data['tcBefore'].values()), 'Unexpected traffic rules')
            lab.require(not lab.get('chaosblades')['items'], 'Another fault is active')
            fault = lab.fault_spec(name, temporary, [services['kafka'], apps['kafka']['ip']], limit)
            record(fault=fault, cleanupStatus='PENDING', schedulerTtl=limit + 60)
            try:
                record(created=lab.api('POST', f'execute?name={name}&durationSec={limit+60}', fault))
                record(operator=lab.wait_for_fault(name, temporary), injectedAt=lab.now(), tcInjected=networks())
                lab.require(all(s['drops'] is not None for s in data['tcInjected'].values()), 'No netem')
                print('Injection confirmed', lab.now(), flush=True)
                started = time.monotonic()
                with ThreadPoolExecutor(max_workers=3) as pool:
                    futures = []
                    for pod in probes.values():
                        futures.append(pool.submit(lab.order, services['cart'], pod['ip'], 'fault'))
                        time.sleep(1)
                    while time.monotonic() - started < limit:
                        failures = {e['podIp'] for e in events if e.get('message', '').startswith('Failed to write message:')}
                        if mode != 'short' and all(p['ip'] in failures for p in probes.values()):
                            break
                        if all(f.done() for f in futures):
                            data['orders'] = baseline + [f.result() for f in futures]
                        record()
                        time.sleep(1)
                    if repaired:
                        record(pendingAtRelease={t: sorted(f.name for f in (lab.REPAIR / t).glob('*.pending'))
                                                 for t in temporary})
                    record(tcEnd=networks(), releaseAt=lab.now(), elapsedSeconds=round(time.monotonic() - started, 3))
                    lab.restore(name)
                    data['orders'] = baseline + [f.result() for f in futures]
            finally:
                if lab.kube('get', 'chaosblade', name, '--ignore-not-found', '-o', 'name'):
                    lab.restore(name)
                record(tcAfter=networks(), restoredAt=lab.now())
                lab.require(all(lab.clean(v) for v in data['tcAfter'].values()), 'Leftover rules')
                record(cleanupStatus='RESTORED')
            print('Restored after', data['elapsedSeconds'], 's', flush=True)
            recovered = time.monotonic()
            record(after=sample())
            controls = [lab.order(services['cart'], pod['ip'], 'control') for pod in probes.values()]
            data['orders'].extend(controls)
            time.sleep(max(0, data['recoverySeconds'] - (time.monotonic() - recovered)))
            record(final=sample(), payments=lab.payment_events(data['orders']),
                   group=lab.kube('exec', 'deploy/kafka', '--', 'env', 'KAFKA_OPTS=',
                                  '/opt/kafka/bin/kafka-consumer-groups.sh', '--bootstrap-server',
                                  'localhost:9092', '--describe', '--group', 'accounting'),
                   probesAfter={t: lab.identity(lab.get('pod', t)) for t in temporary}, appsAfter=healthy())
            if repaired:
                record(pendingAtEnd={t: sorted(f.name for f in (lab.REPAIR / t).glob('*.pending'))
                                     for t in temporary})
            check_controls(controls, data['final'])
            lab.require(probes == data['probesAfter'] and apps == data['appsAfter'], 'Lab changed during run')
            print('3/3 recovery controls on Kafka and in accounting', flush=True)
    except Exception as exc:
        record(error=str(exc))
        raise
    finally:
        if temporary:
            lab.kube('delete', 'pod', *temporary, '--ignore-not-found', '--timeout=45s', timeout=50)
        if repaired:
            for t in temporary:
                spool = lab.REPAIR / t
                if not any(spool.iterdir()):
                    spool.rmdir()
        record(endedAt=lab.now(), probesRemoved=True)
    return folder


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=['short', 'long', 'repair'])
    run(parser.parse_args().mode)
