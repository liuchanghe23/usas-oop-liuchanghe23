"""T12: compare two liveness policies during the same quote outage."""
import http.client
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing

import t11_lab as lab
from template_lab import Run, clock, pause_until, post, SHIPPING, QUOTE


def probe(ip, shipping):
    try:
        with closing(http.client.HTTPConnection(ip, 50050 if shipping else 8090, timeout=.38)) as client:
            return post(client, SHIPPING if shipping else QUOTE)
    except (OSError, http.client.HTTPException):
        return False


def run():
    with Run('T12') as r:
        quote, = r.ready([r.pod('quote', 'dependency')])
        policies = {'external': dict(host=quote['ip'], port=8090), 'local': dict(port=50050)}
        names, services, configs = {}, {}, {}
        for group, target in policies.items():
            labels = {'course-run': r.name, 'policy': group}
            config = dict(livenessProbe=dict(tcpSocket=target, initialDelaySeconds=5, periodSeconds=3,
                                             failureThreshold=2, timeoutSeconds=1),
                          readinessProbe=dict(tcpSocket=dict(port=50050), initialDelaySeconds=18,
                                              periodSeconds=1, failureThreshold=1, timeoutSeconds=1))
            configs[group] = config
            names[group] = [r.pod('shipping', group + str(i), {'QUOTE_ADDR': 'http://' + quote['ip'] + ':8090'},
                                  config, labels, restart='Always') for i in range(2)]
            name = r.create('Service', group, dict(selector=labels, ports=[dict(port=50050)]))
            services[group] = lab.get('svc', name)['spec']['clusterIP']
        all_names = names['external'] + names['local']
        r.ready(all_names)
        samples, history = [], []
        r.save(groups=names, probes=configs, services=services, samples=samples, history=history,
               dependency=quote['name'], period=.5, outageRatio=1.5)
        stop = threading.Event()

        def monitor():
            with ThreadPoolExecutor(max_workers=3) as workers:
                tick = clock()
                while not stop.is_set():
                    row = dict(at=lab.now())
                    jobs = {k: workers.submit(probe, ip, k != 'quote')
                            for k, ip in dict(quote=quote['ip'], **services).items()}
                    row.update({k: job.result() for k, job in jobs.items()})
                    samples.append(row)
                    tick += .5
                    pause_until(tick)

        def observe(seconds):
            deadline = clock() + seconds
            while clock() < deadline:
                row = dict(at=lab.now(), pods={})
                for pod in lab.get('pods', '-l', 'course-run=' + r.name)['items']:
                    name = pod['metadata']['name']
                    if name in all_names:
                        status, = pod['status']['containerStatuses']
                        row['pods'][name] = dict(uid=pod['metadata']['uid'], ready=status['ready'],
                                                 restarts=status['restartCount'])
                history.append(row)
                pause_until(min(deadline, clock() + .65))

        with ThreadPoolExecutor(max_workers=1) as pool:
            monitor_task = pool.submit(monitor)
            try:
                observe(5)
                lab.require(len(samples) >= 8 and all(s['external'] and s['local'] and s['quote']
                                                      for s in samples), 'Bad business baseline')
                with r.network(quote, 9, 'local-port', 8090):
                    observe(9)
                observe(36)
            finally:
                stop.set()
                monitor_task.result()
        events = []
        for ev in lab.get('events')['items']:
            obj = ev['involvedObject']
            if obj['name'] in all_names and ev['reason'] in ('Unhealthy', 'Killing'):
                events.append(dict(name=obj['name'], uid=obj['uid'], reason=ev['reason'], message=ev['message'],
                                   count=ev.get('count', 1), first=ev['firstTimestamp'], last=ev['lastTimestamp']))
        r.save(events=events, final={n: lab.identity(lab.get('pod', n)) for n in all_names})
        print('Failure samples:', {k: sum(not s[k] for s in samples) for k in ['quote', *services]},
              'events:', len(events), flush=True)


if __name__ == '__main__':
    run()
