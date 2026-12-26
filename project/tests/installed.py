"""Offline, installed-package acceptance tests. Uses only disposable synthetic stores."""
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from importlib.metadata import version
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Barrier

import numpy as np
import hive_mailbox as h

CODEC = h.Codec()
LIMITS = h.Limits(slots=2, budget=3*h.N, retain=1, attempts=5)
ENROLLMENT = sha256(b'synthetic fixture, never use for deployment').digest()
KEY = (np.arange(np.prod(h.SHAPE), dtype=np.int32) % 113).astype('<f2').reshape(h.SHAPE)
VALUE = (-KEY - np.float16(3.5)).copy()
RAW = KEY.tobytes() + VALUE.tobytes()
IDENTITY = sha256(RAW).digest()
CFG = h.Config(b'HIVE-worker-test', (IDENTITY,)*64, window=2, capacity=h.N, ttl_ms=1000)
checks = []


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def refuse(label, action, exception=ValueError):
    try:
        action()
    except exception:
        checks.append(label)
        return
    raise RuntimeError('accepted invalid operation: '+label)


def pair(folder):
    h.create_pair(folder, CFG, LIMITS, ENROLLMENT)
    return folder


def sender(folder):
    return h.Sender(folder / 'tx.sqlite3', CFG, LIMITS, ENROLLMENT)


def receiver(folder, now=1000):
    return h.Receiver(folder / 'rx.sqlite3', CFG, LIMITS, ENROLLMENT, timestamp=lambda: now)


def wire(seq, compress=True):
    return CODEC.encode(KEY, VALUE, seq, compress)


def crash(folder, seq, point):
    def stop(event):
        if event == point:
            os._exit(73)
    with sender(folder) as tx, receiver(folder, 2000) as rx:
        if point == 'stage_after_commit':
            tx.stage(seq, wire(seq), hook=stop)
        elif point == 'reserve_after_commit':
            tx.reserve(seq, hook=stop)
        elif point == 'after_bit':
            h.deliver(tx.reserve(seq), rx, CODEC, hook=stop)
        elif point in ('record_after_commit', 'record_after_reply'):
            packet = tx.reserve(seq)
            reply = h.deliver(packet, rx, CODEC)
            tx.receive(seq, reply, hook=stop)
        elif point == 'after_commit':
            h.deliver(tx.reserve(seq), rx, CODEC, hook=stop)
        else:
            tx.resume_expired(seq, folder/'rx.sqlite3', hook=stop)
    raise RuntimeError('crash boundary missing')


def terminate(folder, seq, point):
    args = [sys.executable, '-I', '-B', *(['-O'] if sys.flags.optimize else []),
            str(Path(__file__).resolve()), str(folder), str(seq), point]
    result = subprocess.run(args, timeout=45)
    require(result.returncode == 73, 'child failed before requested boundary')


def exercise_crashes(folder, end, data):
    peer = folder/'rx.sqlite3'
    with sender(folder) as tx, receiver(folder) as rx:
        for seq in range(end):
            tx.stage(seq, None)
            require(tx.receive(seq,h.deliver(tx.reserve(seq),rx,CODEC))=='CANCELLED', 'cancel prefix')
        tx.stage(end, wire(end) if data else None)
        # Leave the receiver accepted but no ACK present at the sender.
        h.deliver(tx.reserve(end), rx, CODEC)
        if data:
            payload, = rx.inspect(include_payloads=True)['pending']
            require(payload['payload']==RAW, 'wrong retained DATA bytes')
            rx.release(end, IDENTITY)
        refuse('unrecorded receipt', lambda: tx.resume_expired(end, peer))
    terminate(folder, end, 'record_after_commit')
    with sender(folder) as tx:
        s = tx.inspect()
        row = s['entries'][-1]
        require(s['cursor']==end and row['reply']=='EXPIRED' and row['epoch']==2 and
                row['local_resolution'] is None and s['locally_confirmed']==[], 'expired state')
        refuse('missing supplied packet', lambda: tx.reconcile(end, None, peer))
        refuse('wrong sibling path', lambda: tx.resume_expired(end, folder/'other.sqlite3'))
        refuse('retry blocked on expiry', lambda: tx.reserve(end), h.Stopped)
    terminate(folder, end, 'after_marker')
    with sender(folder) as tx:
        require(tx.inspect()==s, 'partial resolution escaped rollback')
    terminate(folder, end, 'resolve_after_commit')
    with sender(folder) as tx, receiver(folder, 2000) as rx:
        require(tx.resume_expired(end, peer)=='ALREADY_RECONCILED', 'idempotent restart')
        state = tx.inspect()
        row = state['entries'][-1]
        require(state['cursor']==end+1 and state['floor']==end and
                state['locally_confirmed']==[end] and row['reply']=='EXPIRED' and
                row['local_resolution']==('LOCAL_DATA' if data else 'LOCAL_CANCEL') and
                not state['pending'] and not state['queued_bytes'], 'recovery verdict')
        r = rx.inspect()
        require(r['next_id']==r['floor']==end+1 and r['applied']==r['released']==int(data)
                and not r['pending'], 'inconsistent receiver')
        if end:
            refuse('retired prefix', lambda: tx.stage(end-1, None))
        return dict(confirmed=state['locally_confirmed'], result=row['local_resolution'],
                    reply=row['reply'], cursor=state['cursor'], attempts=row['epoch'])


def admission_restarts(folder):
    # Each fresh child exits immediately at the named transaction boundary.
    expected = [('stage_after_commit', 0, 0), ('reserve_after_commit', 1, 0),
                ('after_bit', 2, 0), ('record_after_reply', 3, 1)]
    trace = []
    for point, epoch, applied in expected:
        terminate(folder, 0, point)
        with sender(folder) as tx, receiver(folder, 2000) as rx:
            row, = tx.inspect()['entries']
            require(row['epoch']==epoch and row['reply'] is None and
                    row['wire_hash']==sha256(wire(0)).hexdigest() and
                    row['saved']==len(wire(0)), 'lost sender state')
            observed = rx.inspect()
            require(observed['next_id']==observed['applied']==applied and
                    observed['queued_bytes']==h.N*applied, 'lost receiver atomicity')
            trace.append([point, row['epoch'], observed['applied']])
    with sender(folder) as tx, receiver(folder, 2000) as rx:
        packet = tx.reserve(0)
        require(h.read_request(packet).epoch==4 and h.read_request(packet).wire==wire(0),
                'unstable request after recovery')
        require(tx.receive(0,h.deliver(packet,rx,CODEC))=='COMMITTED', 'recovered ACK')
        row, = rx.inspect(include_payloads=True)['pending']
        require(row['payload']==RAW and rx.inspect()['applied']==1, 'wrong recovered delivery')
    return trace


def flow(folder):
    with sender(folder) as tx, receiver(folder) as rx:
        first = wire(0, False)
        require(len(first)==h.N+48 and len(wire(0))<len(first), 'codec compression')
        refuse('noncontiguous stage', lambda: tx.stage(1, wire(1)))
        refuse('corrupt bytes', lambda: tx.stage(0, first[:-1]+bytes([first[-1]^1])))
        refuse('K/V swap', lambda: tx.stage(0, CODEC.encode(VALUE,KEY,0,True)))
        require(tx.stage(0, first)=='STAGED', 'stage')
        refuse('immutable DATA', lambda: tx.stage(0, None))
        tx.stage(1, wire(1))
        refuse('full queue', lambda: tx.stage(2,None), h.Full)
        require(tx.inspect()['pending']==2, 'pending evicted')
        request = tx.reserve(0)
        require(h.read_request(request).wire == first, 'request bytes changed')
        late = h.deliver(request,rx,CODEC)
        retry = tx.reserve(0)
        refuse('stale ACK', lambda: tx.receive(0,late))
        ack = h.deliver(retry,rx,CODEC)
        require(tx.receive(0,ack)=='COMMITTED', 'duplicate delivery')
        require(tx.receive(0,ack)=='ALREADY_RECORDED', 'duplicate ACK')
        require(tx.receive(1,h.deliver(tx.reserve(1),rx,CODEC))=='RETRY', 'capacity')
        row, = rx.inspect(include_payloads=True)['pending']
        require(row['seq']==0 and row['payload']==RAW, 'oldest row')
        refuse('out-of-order release', lambda: rx.release(1, IDENTITY))
        rx.release(0,IDENTITY)
    # Real receiver exit after commit. Reissue on the same clock before TTL.
    terminate(folder,1,'after_commit')
    with sender(folder) as tx, receiver(folder, 2000) as rx:
        require(tx.receive(1,h.deliver(tx.reserve(1),rx,CODEC))=='COMMITTED', 'post-commit duplicate')
        row, = rx.inspect(include_payloads=True)['pending']
        require(row['seq']==1 and row['payload']==RAW, 'retried bytes')
        rx.release(1, IDENTITY)
        require(rx.inspect()['applied']==2 and rx.inspect()['released']==2, 'mailbox replay')
        require(tx.inspect()['cursor']==2 and not tx.inspect()['locally_confirmed'], 'ACK accounting')


def contender_case(folder):
    peer = folder/'rx.sqlite3'
    with sender(folder) as tx, receiver(folder) as rx, receiver(folder, 2000) as expired:
        tx.stage(0, wire(0))
        h.deliver(tx.reserve(0),rx,CODEC)
        receipt = h.deliver(tx.reserve(0),expired,CODEC)
        require(tx.receive(0,receipt)=='UNKNOWN_EXPIRED', 'expected expiry')
    barrier = Barrier(2)
    def contend(stored):
        with sender(folder) as tx:
            barrier.wait(timeout=10)
            if stored:
                return tx.resume_expired(0, peer)
            return tx.reconcile(0, receipt, peer)
    with ThreadPoolExecutor(max_workers=2) as pool:
        answers = sorted(pool.map(contend, [False, True]))
    require(answers==['ALREADY_RECONCILED','LOCAL_DATA'], 'nonunique local resolution')
    with receiver(folder) as rx, sender(folder) as tx:
        require(rx.inspect(include_payloads=True)['pending'][0]['payload']==RAW, 'unreleased DATA lost')
        tx.stage(1, None)
        require(tx.receive(1,h.deliver(tx.reserve(1),rx,CODEC))=='CANCELLED','advance after recovery')
        require(tx.inspect()['locally_confirmed']==[0] and tx.inspect()['floor']==1, 'marker retirement')
        refuse('pruned confirmation', lambda: tx.resume_expired(0, peer))
    return answers


def conflict_case(folder, other):
    with sender(folder) as tx, receiver(folder) as rx, receiver(folder, 2000) as expired:
        tx.stage(0, wire(0))
        with sender(other) as alt:
            alt.stage(0,None)
            h.deliver(alt.reserve(0),rx,CODEC)
        receipt = h.deliver(tx.reserve(0),expired,CODEC)
        require(tx.receive(0,receipt)=='UNKNOWN_EXPIRED', 'conflicting history setup')
        refuse('opposite operation', lambda: tx.resume_expired(0, folder/'rx.sqlite3'))
        require(tx.inspect()['pending']==1, 'conflict consumed request')
    with sqlite3.connect(folder/'tx.sqlite3') as db:
        db.execute('UPDATE items SET reply=zeroblob(length(reply)) WHERE seq=0')
    db.close()
    refuse('damaged durable reply', lambda: sender(folder))


def main():
    require(Path(h.__file__).resolve().is_relative_to(Path(sys.prefix).resolve()), 'install the wheel')
    require(h.digest(KEY,VALUE)==IDENTITY and len(RAW)==h.N, 'independent digest')
    if len(sys.argv)==4:
        crash(Path(sys.argv[1]), int(sys.argv[2]), sys.argv[3])
    with TemporaryDirectory(dir=Path.cwd()) as temp:
        root = Path(temp)
        trace = admission_restarts(pair(root/'admission'))
        flow(pair(root/'ordinary'))
        data = exercise_crashes(pair(root/'data'),63,True)
        cancel = exercise_crashes(pair(root/'cancel'),0,False)
        contenders = contender_case(pair(root/'contenders'))
        conflict_case(pair(root/'conflict'),pair(root/'alternate'))
    print(json.dumps(dict(installed=True, version=version('hive-mailbox'),
                          mode='optimized' if sys.flags.optimize else 'normal',
                          sqlite=sqlite3.sqlite_version, data=data, cancel=cancel, admission=trace,
                          frame_sha256=IDENTITY.hex(), contenders=contenders, refused=checks,
                          counts=dict(process_exits=11, contenders=2, max_completed=64,
                                      exact_payloads=5, refusals=len(checks)))))


if __name__ == '__main__':
    main()
