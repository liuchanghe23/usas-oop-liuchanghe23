"""Bounded T11 lab operations for disposable, single-request checkout pods."""
import json
import os
import re
import subprocess
import time
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] / '.local/t11-tools'
NS = 'oop-t11'
REPAIR = Path('/var/tmp/oop-t11-repair')
CHECKOUT = 'ghcr.io/open-telemetry/demo@sha256:5835cc2c382533bc5532c4958f9fbbc93ae38a4090dd66d7ddafdf00a5b359be'


def now():
    return datetime.now(timezone.utc).isoformat()


def cmd(*args, data=None, timeout=25):
    p = subprocess.run(args, input=data, capture_output=True, text=True, timeout=timeout)
    if p.returncode:
        raise RuntimeError(p.stderr[:1000])
    return p.stdout.strip()


def kube(*args, **kwargs):
    return cmd('k3s', 'kubectl', '-n', NS, *args, **kwargs)


def get(kind, *args):
    return json.loads(kube('get', kind, *args, '-o', 'json'))


def api(method, path, payload=None):
    data = json.dumps(payload).encode() if payload else None
    req = urllib.request.Request('http://127.0.0.1:8103/api/faults/' + path, data=data, method=method,
                                 headers={'Content-Type': 'application/json'})
    with urllib.request.urlopen(req, timeout=35) as response:
        result = json.load(response)
    if not result.get('success'):
        raise RuntimeError(result)
    return result['data']


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def order(cart, checkout, phase):
    trace = uuid.uuid4().hex
    user = 't11-' + uuid.uuid4().hex
    item = dict(phase=phase, traceId=trace, podIp=checkout, startedAt=now())

    def rpc(addr, method, payload):
        return json.loads(cmd(str(ROOT / 'grpcurl'), '-plaintext', '-max-time', '12',
                              '-H', f'traceparent: 00-{trace}-0123456789abcdef-01',
                              '-import-path', str(ROOT / 'otel-3.1.0/pb'), '-proto', 'demo.proto',
                              '-d', json.dumps(payload), addr, 'oteldemo.' + method, timeout=16))
    rpc(cart + ':7070', 'CartService/AddItem', dict(userId=user, item=dict(productId='L9ECAV7KIM', quantity=1)))
    item['placeOrderAt'] = now()
    try:
        result = rpc(checkout + ':5050', 'CheckoutService/PlaceOrder', dict(
            userId=user, userCurrency='USD', email='t11@example.invalid',
            address=dict(streetAddress='1 Test Street', city='Test City', state='CA',
                         country='United States', zipCode='94043'),
            creditCard=dict(creditCardNumber='4111111111111111', creditCardCvv=123,
                            creditCardExpirationYear=2030, creditCardExpirationMonth=12)))['order']
        item.update(responseId=result['orderId'], responseTrackingId=result['shippingTrackingId'])
    except RuntimeError as error:
        item['rpcError'] = str(error)
    item['endedAt'] = now()
    return item


def database():
    return kube('exec', 'deploy/astronomy-db', '--', 'psql', '-U', 'postgres', '-d', 'astronomy_db',
                '-Atc', 'SELECT order_id FROM accounting."order" ORDER BY order_id').splitlines()


def payment_events(orders):
    events = []
    traces = {o['traceId'] for o in orders}
    for line in kube('logs', 'deploy/payment', '--since=30m').splitlines():
        if not line.startswith('{'):
            continue
        event = json.loads(line)
        if event.get('trace_id') in traces and event.get('msg') == 'Transaction complete.':
            events.append(dict(traceId=event['trace_id'], transactionId=event['transactionId'], atMs=event['time']))
    return events


def checkout_spec(name, endpoint, repaired=False):
    template = get('deploy', 'checkout')['spec']['template']['spec']
    container, = template['containers']
    require(container['image'] == CHECKOUT, 'Unexpected checkout image')
    env = {e['name']: e.get('value') for e in container['env']}
    require(env.get('KAFKA_ADDR') == 'kafka:9092' and env.get('KAFKA_TOPIC') == 'orders', 'Kafka settings')
    for variable in container['env']:
        if variable['name'] == 'OTEL_EXPORTER_OTLP_ENDPOINT':
            variable['value'] = endpoint
    container['env'].extend([dict(name=k, value='500') for k in ('OTEL_BSP_SCHEDULE_DELAY', 'OTEL_BLRP_SCHEDULE_DELAY')])
    # No service selects these pods. Only this script calls their individual IPs.
    pod = dict(apiVersion='v1', kind='Pod', metadata=dict(name=name, labels={'t11-probe': name}),
                spec=dict(containers=[container], restartPolicy='Never', automountServiceAccountToken=False,
                          activeDeadlineSeconds=900, terminationGracePeriodSeconds=2, nodeName=NS))
    if repaired:
        spool = REPAIR / name
        spool.mkdir(mode=0o700)
        os.chown(spool, 65532, 65532)
        container['command'] = ['/usr/src/app/checkout-retry']
        container['volumeMounts'] = [
            dict(name='retry', mountPath=container['command'][0], readOnly=True),
            dict(name='spool', mountPath='/var/spool/t11')]
        pod['spec']['volumes'] = [
            dict(name='retry', hostPath=dict(path=str(REPAIR / 'checkout'), type='File')),
            dict(name='spool', hostPath=dict(path=str(spool), type='Directory'))]
    return pod


def identity(pod):
    status, = pod['status']['containerStatuses']
    require(status['ready'] and pod['spec']['nodeName'] == NS, 'Pod not ready in the T11 lab')
    return dict(name=pod['metadata']['name'], uid=pod['metadata']['uid'], ip=pod['status']['podIP'],
                container=status['containerID'], image=status['imageID'], restarts=status['restartCount'])


def pid_for(pod):
    container = pod['container'].split('://')[1]
    return str(json.loads(cmd('k3s', 'crictl', 'inspect', container))['info']['pid'])


def tc(pid):
    def read(kind):
        return cmd('nsenter', '--target', pid, '--net', 'tc', '-s', kind, 'show', 'dev', 'eth0')
    qdisc = read('qdisc')
    drops = re.search(r'qdisc netem .*loss 100%[^\n]*\n[^\n]*dropped (\d+)', qdisc)
    return dict(qdisc=qdisc, filters=read('filter'), drops=int(drops[1]) if drops else None)


def clean(state):
    return not state['filters'] and 'netem' not in state['qdisc']


def fault_spec(name, targets, addresses, seconds):
    settings = {'names': targets, 'namespace': [NS], 'interface': ['eth0'], 'percent': ['100'],
                'remote-port': ['9092'], 'destination-ip': addresses,
                'use-sidecar-container-network': ['true'], 'timeout': [str(seconds + 35)]}
    experiment = dict(scope='pod', target='network', action='loss',
                      matchers=[dict(name=k, value=v) for k, v in settings.items()])
    return dict(apiVersion='chaosblade.io/v1alpha1', kind='ChaosBlade', metadata=dict(name=name),
                spec=dict(experiments=[experiment]))


def wait_for_fault(name, targets):
    for _ in range(25):
        status = get('chaosblade', name).get('status', {})
        require(status.get('phase') != 'Error', str(status))
        if status.get('phase') == 'Running':
            exp, = status['expStatuses']
            hits = exp.get('resStatuses', [])
            require(exp.get('success') and len(hits) == len(targets) and
                    {r['identifier'].split('/')[2] for r in hits if r.get('success')} == set(targets),
                    'Unexpected injection targets: ' + str(status))
            return status
        time.sleep(1)
    raise RuntimeError('Fault not confirmed')


def restore(name):
    try:
        api('DELETE', name)
    except Exception:
        # Fall back only for the uniquely named fault created here.
        kube('delete', 'chaosblade', name, '--ignore-not-found', '--wait=false')
    for _ in range(20):
        if not kube('get', 'chaosblade', name, '--ignore-not-found', '-o', 'name'):
            return
        time.sleep(1)
    raise RuntimeError('Fault deletion not confirmed')
