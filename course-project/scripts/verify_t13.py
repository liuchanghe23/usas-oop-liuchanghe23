"""T13: persistent HTTP/1.1 connections, one request per Ready replica per round."""
import http.client
from contextlib import ExitStack, closing

import t11_lab as lab
from template_lab import Run, clock, pause_until, post


def run():
    with Run('T13') as r, ExitStack() as stack:
        names = [r.pod('quote', str(i)) for i in range(3)]
        pods = r.ready(names)
        clients = [stack.enter_context(closing(http.client.HTTPConnection(p['ip'], 8090, timeout=.2)))
                   for p in pods]
        for client in clients:
            lab.require(post(client), 'Warm-up failed')
        ports = [c.sock.getsockname()[1] for c in clients]
        r.save(ports=ports, targets=names, timeoutMs=200, delayMs=140, settleSeconds=60,
               strategy='round-robin across Ready pods, one persistent socket per backend')

        def sample(phase, seconds, start):
            rounds = []
            r.data[phase] = rounds
            for i in range(seconds):
                pause_until(start + i)
                if i % 3 == 0:
                    statuses = {p['metadata']['name']: p['status']['containerStatuses'][0]
                                for p in lab.get('pods', '-l', 'course-run=' + r.name)['items']}
                    ready = [statuses[n]['ready'] and statuses[n]['restartCount'] == 0 for n in names]
                row = dict(t=round(clock() - start, 3), ready=ready, ms=[])
                rounds.append(row)
                for j, client in enumerate(clients):
                    if not ready[j]:
                        row['ms'].append(None)
                        continue
                    lab.require(client.sock.getsockname()[1] == ports[j], 'Unexpected reconnect')
                    t = clock()
                    lab.require(post(client), 'Invalid quote')
                    row['ms'].append(round((clock() - t) * 1000, 3))
                if i % 10 == 0:
                    r.save()
            pause_until(start + seconds)
            r.save()
            print(phase, len(rounds), rounds[-1], flush=True)

        sample('baseline', 15, clock())
        with r.network(pods[0], 300, 'remote-port', ports[0], delay_ms=140) as start:
            sample('during', 300, start)
        sample('recovery', 15, clock())


if __name__ == '__main__':
    run()
