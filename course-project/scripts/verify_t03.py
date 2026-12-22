"""T03: instrumented HTTP caller and relay variant, real OTel Demo quote backend."""
import http.client
import socket
import threading
import time
import uuid
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import t11_lab as lab
from template_lab import Run, clock, pause_until, post


def run():
    with Run('T03') as r:
        pod, = r.ready([r.pod('quote', 'quote')])
        rows = {}
        busy = threading.Event()
        # Caller and intermediate service share one monotonic clock, not a timeout.
        class Relay(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                trace = self.headers['traceparent'].split('-')[1]
                row = rows[trace]
                row.update(calleeTrace=trace, enteredNs=time.monotonic_ns())
                try:
                    busy.set()
                    row.update(outboundNs=time.monotonic_ns(), port=downstream.sock.getsockname()[1])
                    ok = post(downstream, trace=trace)
                    row.update(quoteOk=ok, completedNs=time.monotonic_ns())
                    # Observe EOF after doing the work. The relay intentionally ignores early cancellation.
                    readable = self.connection.recv(1, socket.MSG_PEEK | socket.MSG_DONTWAIT)
                    row['peerClosed'] = readable == b''
                except BlockingIOError:
                    row['peerClosed'] = False
                finally:
                    busy.clear()
                if not row.get('peerClosed'):
                    self.send_response(200 if row.get('quoteOk') else 502)
                    self.end_headers()

        with closing(http.client.HTTPConnection(pod['ip'], 8090, timeout=.3)) as downstream, \
                ThreadingHTTPServer(('127.0.0.1', 0), Relay) as relay:
            lab.require(post(downstream), 'Invalid warmup quote')
            port = downstream.sock.getsockname()[1]
            r.save(callerMs=100, calleeMs=300, attempts=1, delayMs=200, port=port, rows=rows,
                   fixture='local caller -> independent relay -> Demo quote', occupancy={})
            thread = threading.Thread(target=relay.serve_forever, daemon=True)
            thread.start()

            def sample(phase, seconds, start):
                stats = {'busy': 0, 'samples': 0}
                r.data['occupancy'][phase] = stats
                stop = threading.Event()

                def sampler():
                    while not stop.wait(.005):
                        stats['busy'] += int(busy.is_set())
                        stats['samples'] += 1

                observer = threading.Thread(target=sampler)
                observer.start()
                try:
                    for i in range(seconds * 2):
                        pause_until(start + i * .5)
                        lab.require(not busy.is_set(), 'Overlapping relay requests')
                        trace = uuid.uuid4().hex
                        row = rows[trace] = dict(phase=phase, startedNs=time.monotonic_ns(),
                                                 t=round(clock() - start, 3))
                        with closing(http.client.HTTPConnection(*relay.server_address, timeout=.1)) as client:
                            client.request('GET', '/', headers={'traceparent': f'00-{trace}-0123456789abcdef-01'})
                            try:
                                reply = client.getresponse()
                                row['success'] = reply.status == 200
                                reply.read()
                            except TimeoutError:
                                row['timeoutNs'] = time.monotonic_ns()
                        row['closedNs'] = time.monotonic_ns()
                        if i % 20 == 0:
                            r.save()
                    pause_until(start + seconds)
                finally:
                    stop.set()
                    observer.join()
                r.save()
                print(phase, stats, flush=True)

            try:
                sample('baseline', 10, clock())
                with r.network(pod, 120, 'remote-port', port, delay_ms=200) as start:
                    sample('during', 120, start)
                sample('recovery', 10, clock())
            finally:
                relay.shutdown()
                thread.join()


if __name__ == '__main__':
    run()
