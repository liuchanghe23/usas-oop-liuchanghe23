"""Read only the fields needed to join checkout, Kafka and accounting in the T11 lab."""
import contextlib
import ipaddress
import re
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

from kafka import KafkaConsumer, TopicPartition
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest


def attributes(items):
    return {a.key: getattr(a.value, a.value.WhichOneof('value')) for a in items
            if a.value.WhichOneof('value') in ('string_value', 'bool_value', 'int_value')}


def parse_otlp(path, body):
    if path == '/v1/logs':
        for resource in ExportLogsServiceRequest.FromString(body).resource_logs:
            for scope in resource.scope_logs:
                for log in scope.log_records:
                    message = log.body.string_value.strip()
                    if message.startswith(('Failed to write message:', 'Successful to write message.',
                                           'client/metadata', 'Failed refreshing metadata', 'Retrying batch',
                                           'Failed retrying batch', 'producer/broker/', 'Context canceled',
                                           'Failed to send message to Kafka', 'T11 ')):
                        yield dict(atNs=log.time_unix_nano, message=message, traceId=log.trace_id.hex())
    elif path == '/v1/traces':
        for resource in ExportTraceServiceRequest.FromString(body).resource_spans:
            for scope in resource.scope_spans:
                for span in scope.spans:
                    data = attributes(span.attributes)
                    item = dict(traceId=span.trace_id.hex(), startNs=span.start_time_unix_nano,
                                endNs=span.end_time_unix_nano, spanId=span.span_id.hex(),
                                parentId=span.parent_span_id.hex(), span=span.name)
                    if 'demo.order.id' in data:
                        item.update(orderId=data['demo.order.id'], trackingId=data.get('demo.shipping.tracking.id'),
                                    transactionIds=[attributes(e.attributes).get('demo.payment.transaction.id')
                                                    for e in span.events if e.name == 'charged'])
                        yield item
                    elif span.name == 'orders publish':
                        item.update(success=data.get('messaging.kafka.producer.success'),
                                    status=span.status.message)
                        yield item


@contextlib.contextmanager
def observe(gateway, events):
    """Receive OTLP only on the local CNI bridge. Each disposable pod has its own IP."""
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            size = int(self.headers.get('Content-Length', '0'))
            if not 0 <= size <= 4_000_000:
                self.send_error(413)
                return
            for event in parse_otlp(self.path, self.rfile.read(size)):
                events.append(dict(podIp=self.client_address[0], **event))
            self.send_response(200)
            self.send_header('Content-Type', 'application/x-protobuf')
            self.send_header('Content-Length', '0')
            self.end_headers()

    if not ipaddress.ip_address(gateway).is_private:
        raise ValueError('Expected a private CNI bridge')
    with ThreadingHTTPServer((gateway, 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f'http://{gateway}:{server.server_port}'
        finally:
            server.shutdown()
            thread.join()


def broker_snapshot(address):
    """Read a finite offset interval, without joining or committing to the accounting group."""
    resolve = socket.getaddrinfo

    def lab_dns(host, *args, **kw):
        return resolve(address if host == 'kafka' else host, *args, **kw)

    # The broker advertises its cluster-internal DNS name. No host DNS changes.
    with patch.object(socket, 'getaddrinfo', lab_dns), contextlib.closing(KafkaConsumer(
            bootstrap_servers=[f'{address}:9092'], group_id=None, enable_auto_commit=False,
            request_timeout_ms=15000, api_version=(3, 0, 0), auto_offset_reset='none')) as consumer:
        partitions = consumer.partitions_for_topic('orders')
        if partitions != {0}:
            raise RuntimeError(f'Expected one orders partition, found {partitions}')
        tp = TopicPartition('orders', 0)
        consumer.assign([tp])
        start = consumer.beginning_offsets([tp])[tp]
        end = consumer.end_offsets([tp])[tp]
        consumer.seek(tp, start)
        records = []
        deadline = time.monotonic() + 15
        while start + len(records) < end:
            if time.monotonic() > deadline:
                raise RuntimeError('Incomplete orders partition scan')
            for record in consumer.poll(timeout_ms=1000).get(tp, []):
                if record.offset >= end:
                    break
                # OrderResult protobuf fields 1 and 2 are canonical 36-byte UUIDs in this build.
                ids = re.match(rb'\x0a\x24([0-9a-f-]{36})\x12\x24([0-9a-f-]{36})', record.value)
                if not ids or record.offset != start + len(records):
                    raise ValueError('Unexpected OrderResult encoding or non-contiguous offsets')
                headers = dict(record.headers)
                parent = headers.get('traceparent', b'').decode().split('-')
                records.append(dict(offset=record.offset, orderId=ids[1].decode(), trackingId=ids[2].decode(),
                                    traceId=parent[1] if len(parent) == 4 else None,
                                    producerSpanId=parent[2] if len(parent) == 4 else None))
        return dict(topic='orders', partition=0, begin=start, end=end, records=records)
