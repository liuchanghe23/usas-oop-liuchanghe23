"""T10: exercise accounting's real auto-commit window in the disposable lab."""
import contextlib
import hashlib
import os
import signal
import socket
import time
import uuid
from unittest.mock import patch

from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic

import t11_lab as lab
from template_lab import Run, clock, pause_until


def order_result(oid):
    # Single-item fixture, demo.proto OrderResult, fields 1..5. All lengths < 128.
    def field(n, value):
        raw = value.encode() if isinstance(value, str) else value
        return bytes([n * 8 + 2, len(raw)]) + raw
    cost = field(1, 'USD') + bytes([16, 8])
    address = field(1, '1 Lab St') + field(2, 'Lab') + field(3, 'CA') + field(4, 'US') + field(5, '94043')
    item = field(1, 'L9ECAV7KIM') + bytes([16, 1])
    return (field(1, oid) + field(2, str(uuid.uuid4())) + field(3, cost)
            + field(4, address) + field(5, field(1, item) + field(2, cost)))


def sql(query):
    return lab.kube('exec', 'deploy/astronomy-db', '--', 'psql', '-U', 'postgres',
                    '-d', 'astronomy_db', '-Atc', query)


def counts(oid):
    cols = [f"""(select count(*) from accounting."{table}" where order_id='{uuid.UUID(oid)}')"""
            for table in ('order', 'orderitem', 'shipping')]
    return list(map(int, sql('select ' + ','.join(cols)).split('|')))


def wait(check, timeout=90):
    end = clock() + timeout
    while clock() < end:
        value = check()
        if value:
            return value
        time.sleep(.25)
    raise TimeoutError('Missing expected observation')


def stop_temporary(r, pod):
    # A pidfd cannot be redirected by PID reuse. Never stop a Deployment's consumer.
    fd = os.pidfd_open(int(lab.pid_for(pod)))
    try:
        current = lab.get('pod', pod['name'])
        lab.require(current['metadata']['labels'].get('course-run') == r.name
                    and lab.identity(current) == pod and pod['name'] == r.name + '-consumer',
                    'Refusing to touch any other container')
        signal.pidfd_send_signal(fd, signal.SIGKILL)
    finally:
        os.close(fd)


def replay(r, config, admin, tp):
    def committed():
        entry = admin.list_consumer_group_offsets('accounting').get(tp)
        return entry.offset if entry else None

    def publish(phase):
        oid = str(uuid.uuid4())
        payload = order_result(oid)
        record = producer.send(tp.topic, key=oid.encode(), value=payload, partition=0).get(timeout=10)
        row = dict(phase=phase, orderId=oid, sentAt=lab.now(), offset=record.offset,
                   sha256=hashlib.sha256(payload).hexdigest())
        r.data['messages'].append(row)
        wait(lambda: counts(oid)[0], 100)
        row.update(writtenAt=lab.now(), first=counts(oid), committedAfterWrite=committed())
        return row

    def complete(row):
        wait(lambda: committed() == row['offset'] + 1, 105)
        row.update(committed=committed(), observedAt=lab.now(), final=counts(row['orderId']))
        r.save()

    name = r.pod('accounting', 'consumer', env={'KAFKA_TOPIC': tp.topic}, restart='Always')
    pod, = r.ready([name])
    with contextlib.closing(KafkaProducer(**config, acks='all', retries=0)) as producer:
        for i in range(5):
            if i:
                pause_until(last_stop + 60)
            complete(publish('baseline'))
            row = publish('challenge')
            row.update(before=pod)
            if row['committedAfterWrite'] == row['offset']:
                stop_temporary(r, pod)
                last_stop = clock()
                row.update(stoppedAt=lab.now(), committedAtStop=committed())
                r.save()
                print('Stopped temporary consumer', i + 1, lab.now(), flush=True)
                complete(row)
                pod = lab.identity(lab.get('pod', name))
                old = lab.kube('logs', name, '--previous', '--timestamps')
                new = lab.kube('logs', name, '--timestamps')
                def received(log):
                    return [s.split()[0] for s in log.splitlines() if row['orderId'] in s and 'Order details:' in s]
                row.update(after=pod, receivedBefore=received(old), receivedAfter=received(new),
                           skipped=[s.split()[0] for s in new.splitlines() if 'Duplicate order received, skipping.' in s])
            else:
                last_stop = clock()
                complete(row)
            r.save()
            print('Round', i + 1, row['final'], row.get('receivedAfter'), row.get('skipped'), flush=True)
        complete(publish('recovery'))

    with contextlib.closing(KafkaConsumer(**config, group_id=None, enable_auto_commit=False)) as reader:
        reader.assign([tp])
        reader.seek(tp, 0)
        end = reader.end_offsets([tp])[tp]
        messages = []
        while len(messages) < end:
            batch = reader.poll(timeout_ms=5000).get(tp, [])
            lab.require(batch, 'Incomplete Kafka scan')
            messages.extend(dict(offset=m.offset, orderId=m.key.decode(),
                                 sha256=hashlib.sha256(m.value).hexdigest()) for m in batch)
        r.save(scan=messages, end=end)
    lab.kube('delete', 'pod', name, '--wait=true')
    r.save(groupState=wait(lambda: 'Stable' if admin.describe_consumer_groups(
        ['accounting'])[0].state == 'Stable' else None))


def run():
    ip = lab.get('svc', 'kafka')['spec']['clusterIP']
    config = dict(bootstrap_servers=ip + ':9092', api_version=(3, 0, 0))
    resolve = socket.getaddrinfo

    def dns(host, *args, **kwargs):
        return resolve(ip if host == 'kafka' else host, *args, **kwargs)

    with patch.object(socket, 'getaddrinfo', dns), contextlib.closing(KafkaAdminClient(**config)) as admin:
        r = Run('T10')
        tp = TopicPartition(r.name, 0)
        r.save(topic=tp.topic, partition=0, group='accounting', messages=[], mechanism='SIGKILL via pidfd')
        lab.require(tp.topic not in admin.list_topics(), 'Topic already exists')
        admin.create_topics([NewTopic(tp.topic, num_partitions=1, replication_factor=1)])
        try:
            with r:
                replay(r, config, admin, tp)
        finally:
            admin.delete_topics([tp.topic])
            r.save(topicDeleted=wait(lambda: tp.topic not in admin.list_topics()))
            # Only remove the freshly generated UUIDs; the schema cascades to child rows.
            ids = ','.join("'" + str(uuid.UUID(m['orderId'])) + "'" for m in r.data['messages'])
            if ids and r.data['cleaned']:
                r.save(removed=sql(f'DELETE FROM accounting."order" WHERE order_id IN ({ids})'))


if __name__ == '__main__':
    run()
