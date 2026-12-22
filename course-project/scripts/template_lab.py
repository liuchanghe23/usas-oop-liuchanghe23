"""Disposable fixtures for the pinned, single-node OTel Demo course lab."""
import contextlib
import json
import time
import uuid

import t11_lab as lab

IMAGES = {
    'quote': 'b6ab106c25defd5072bcad7d22cdb7895bc7cf5a8fd9dd9f2c5c94d65b6bf5b5',
    'shipping': '9ac833f24c4976202be61308d7d53038882c13b793029a8fd59d39bb9fadd674',
    'accounting': '24c7a4d180d510179e5f9cbc8cc962804ff5472ada52b9ce6536878d16442f99',
}
QUOTE = ('/getquote', '{"numberOfItems":1}')
SHIPPING = ('/get-quote', '{"items":[{"productId":"L9ECAV7KIM","quantity":1}]}')
clock = time.monotonic


def pause_until(deadline):
    time.sleep(max(0, deadline - clock()))


def post(client, route=QUOTE, trace=None):
    path, body = route
    headers = {'Content-Type': 'application/json'}
    if trace:
        headers['traceparent'] = f'00-{trace}-0123456789abcdef-01'
    client.request('POST', path, body, headers)
    response = client.getresponse()
    data = response.read()
    return response.status == 200 and (json.loads(data) == 8.99 if route == QUOTE
                                      else json.loads(data)['cost_usd']['units'] == 8)


class Run:
    def __init__(self, case):
        node, = lab.get('nodes')['items']
        lab.require(node['metadata']['name'] == lab.NS, 'Expected the isolated course cluster')
        self.name = case.lower() + '-' + uuid.uuid4().hex[:10]
        self.folder = lab.ROOT / 'runs' / self.name
        self.folder.mkdir(parents=True)
        self.data = dict(case=case, name=self.name, startedAt=lab.now(), namespace=lab.NS,
                         version=node['status']['nodeInfo']['kubeletVersion'], pods={}, cleaned=False)
        self.resources = []
        print(self.folder, flush=True)

    def save(self, **updates):
        self.data.update(updates)
        path = self.folder / 'evidence.json'
        tmp = path.with_suffix('.tmp')
        tmp.write_text(json.dumps(self.data, ensure_ascii=False, separators=(',', ':')) + '\n')
        tmp.replace(path)

    def create(self, kind, suffix, spec, labels=None):
        name = self.name + '-' + suffix
        meta = dict(name=name, labels={'course-run': self.name, **(labels or {})})
        obj = dict(apiVersion='v1', kind=kind, metadata=meta, spec=spec)
        lab.kube('create', '-f', '-', data=json.dumps(obj))
        self.resources.append((kind, name))
        return name

    def pod(self, app, suffix, env=None, probes=None, labels=None, restart='Never'):
        deploy = lab.get('deploy', app)['spec']
        c, = deploy['template']['spec']['containers']
        lab.require(c['image'] == 'ghcr.io/open-telemetry/demo@sha256:' + IMAGES[app], 'Image mismatch')
        self.data.setdefault('base', {})[app] = dict(replicas=deploy['replicas'],
            readiness=c.get('readinessProbe'), liveness=c.get('livenessProbe'))
        for key, value in (env or {}).items():
            entry, = [x for x in c['env'] if x['name'] == key]
            entry['value'] = value
        c.update(probes or {})
        spec = dict(containers=[c], restartPolicy=restart, automountServiceAccountToken=False,
                    activeDeadlineSeconds=900, terminationGracePeriodSeconds=1, nodeName=lab.NS)
        return self.create('Pod', suffix, spec, labels)

    def ready(self, names):
        lab.kube('wait', '--for=condition=ready', '--timeout=75s', *['pod/' + n for n in names], timeout=85)
        pods = [lab.identity(lab.get('pod', n)) for n in names]
        self.data['pods'].update({p['name']: p for p in pods})
        self.save()
        return pods

    @contextlib.contextmanager
    def network(self, pod, seconds, port_key, port, delay_ms=None):
        lab.require(pod['name'] in self.data['pods'] and not lab.get('chaosblades')['items'],
                    'Expected an isolated target and no concurrent network experiment')
        pid = lab.pid_for(pod)
        settings = {'names': [pod['name']], 'namespace': [lab.NS], 'interface': ['eth0'],
                    port_key: [str(port)], 'use-sidecar-container-network': ['true'],
                    'timeout': [str(seconds + 35)]}
        if delay_ms:
            settings['time'] = [str(delay_ms)]
        else:
            settings['percent'] = ['100']
        exp = dict(scope='pod', target='network', action='delay' if delay_ms else 'loss',
                   matchers=[dict(name=k, value=v) for k, v in settings.items()])
        cr = dict(apiVersion='chaosblade.io/v1alpha1', kind='ChaosBlade',
                  metadata=dict(name=self.name), spec=dict(experiments=[exp]))
        self.save(fault=cr, tcBefore=lab.tc(pid), requestedAt=lab.now())
        lab.require(lab.clean(self.data['tcBefore']), 'Existing network rules')
        try:
            lab.api('POST', f'execute?name={self.name}&durationSec={seconds + 60}', cr)
            self.save(operator=lab.wait_for_fault(self.name, [pod['name']]), tcInjected=lab.tc(pid),
                      injectedAt=lab.now())
            lab.require('netem' in self.data['tcInjected']['qdisc'], 'Missing traffic control')
            print('Injection confirmed', lab.now(), flush=True)
            started = clock()
            yield started
            self.save(elapsed=round(clock() - started, 3), tcEnd=lab.tc(pid))
        finally:
            self.save(releaseAt=lab.now())
            lab.restore(self.name)
            self.save(tcAfter=lab.tc(pid), restoredAt=lab.now())
            lab.require(lab.clean(self.data['tcAfter']), 'Network rules remain')

    def __enter__(self):
        return self

    def __exit__(self, kind, error, tb):
        if error:
            self.save(error=kind.__name__)
        for resource, name in reversed(self.resources):
            lab.kube('delete', resource, name, '--ignore-not-found', '--wait=false')
        lab.kube('wait', '--for=delete', 'pod', '-l', 'course-run=' + self.name, '--timeout=60s', timeout=65)
        self.save(cleaned=not lab.get('pod,svc', '-l', 'course-run=' + self.name)['items'], endedAt=lab.now())
        print('Cleaned:', self.data['cleaned'], flush=True)
