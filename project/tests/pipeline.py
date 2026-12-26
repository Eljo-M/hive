"""Local three-process delivery. Only synthetic stores and ephemeral loopback ports."""
from contextlib import closing, contextmanager
from hashlib import sha256, shake_256
from importlib.metadata import version
import json
import multiprocessing as mp
import os
from pathlib import Path
import secrets
import shutil
import sqlite3
import sys
from tempfile import TemporaryDirectory
from time import perf_counter_ns, sleep
import tomllib

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
SOURCE = sys.argv[1:] == ['--source']
if SOURCE:
    sys.path.insert(0, str(ROOT/'src'))
import hive_mailbox as h
from hive_mailbox import service
from hive_mailbox.consumer import Consumer, provision

MODE = 'optimized' if sys.flags.optimize else 'normal'
LIMITS = h.Limits(slots=2, attempts=3)
FAULTS = {'before_effect_commit': 71, 'after_effect_commit': 72, 'after_release': 74}


def require(ok, why):
    if not ok:
        raise RuntimeError(why)


def raw(seq):
    return shake_256(b'HIVE consumer fixture v1' + bytes([seq])).digest(h.N)


def setup(folder, count, limits=LIMITS):
    config = h.Config(secrets.token_bytes(16), tuple(sha256(raw(i)).digest() for i in range(count)),
                      ttl_ms=300000, capacity=h.N)
    spec = (folder, config, limits, secrets.token_bytes(32))
    provision(*spec)
    return spec


def sender(spec):
    return h.Sender(spec[0]/'tx.sqlite3', *spec[1:])


def stage(tx, seq):
    k, v = np.frombuffer(raw(seq), dtype='<f2').reshape((2, *h.SHAPE))
    tx.stage(seq, h.Codec().encode(k, v, seq, compress=False))


def worker(spec, role, pipe):
    """The supervisor receives progress only. No tensor bytes or ACKs travel by pipe."""
    dropped = False

    def hook(event):
        nonlocal dropped
        if role in FAULTS and event == role:
            os._exit(FAULTS[role])
        if role == 'listener' and event == 'before_ack' and not dropped:
            if sink.inspect()['next_id'] == len(spec[1].expected):
                dropped = True
                raise ConnectionResetError('test disconnect before final ACK')
        if role == 'slow' and event == 'after_effect_commit':
            sleep(0.075)
        if event in ('APPLIED', 'REPLAYED'):
            pipe.send(event)

    with pipe, Consumer(*spec) as sink:
        pipe.send((os.getpid(), MODE))
        if role in ('listener', 'steady'):
            result = service.listen(sink, pipe.send, timeout=90, hook=hook)
            require(dropped == (role == 'listener'), 'unexpected final disconnect behavior')
        else:
            result = service.consume(sink, timeout=90, hook=hook)
        pipe.send(result)


def message(pipe):
    require(pipe.poll(20), 'worker did not respond')
    return pipe.recv()


@contextmanager
def process(spec, role):
    ctx = mp.get_context('spawn')
    output, child = ctx.Pipe(duplex=False)
    proc = ctx.Process(target=worker, args=(spec, role, child))
    with output:
        proc.start()
        child.close()
        try:
            pid, mode = message(output)
            require(pid == proc.pid and pid != os.getpid() and mode == MODE, 'worker identity')
            yield proc, output
            proc.join(20)
            require(proc.exitcode == FAULTS.get(role, 0), 'unexpected exit for ' + role)
        finally:
            if proc.is_alive():
                proc.kill()
                proc.join(10)
            proc.close()


def crash(spec, role):
    with process(spec, role) as (proc, _):
        proc.join(20)
        code = proc.exitcode
    with Consumer(*spec) as reopened:
        state = reopened.inspect()
        return [role, code, state['count'], state['total'], state['released'], state['queued_bytes']]


def delivery(folder):
    spec = setup(folder, 2)
    steps = []
    with process(spec, 'listener') as (server, replies):
        port = message(replies)

        def send(tx, sink, expected, **kwargs):
            actual = service.send_head(tx, sink, port, **kwargs)
            require(actual == expected, 'unexpected sender outcome ' + actual)
            state = tx.inspect()
            row = state['entries'][-1 if state['cursor'] else 0]
            steps.append([actual, state['cursor'], row['epoch'], row['reply']])

        with sender(spec) as tx, Consumer(*spec) as sink:
            stage(tx, 0)
            send(tx, sink, 'COMMITTED')
            stage(tx, 1)
            send(tx, sink, 'CAPACITY_TIMEOUT', timeout=1)
            full = tx.inspect()
            send(tx, sink, 'CAPACITY_TIMEOUT', timeout=0.05)
            require(tx.inspect() == full and sink.inspect()['queued_bytes'] == h.N,
                    'spent an attempt while waiting for capacity')
        crashes = [crash(spec, name) for name in ('before_effect_commit', 'after_effect_commit')]
        require(crashes == [['before_effect_commit', 71, 0, 0, 0, h.N],
                            ['after_effect_commit', 72, 1, sum(raw(0)), 0, h.N]],
                'wrong rollback or commit boundary')
        with process(spec, 'slow') as (worker_proc, events):
            require(worker_proc.pid != server.pid, 'workers share a process')
            with sender(spec) as tx, Consumer(*spec) as sink:
                send(tx, sink, 'UNKNOWN')
                pending = tx.inspect()
                require(pending['cursor'] == 1 and pending['pending'] == 1
                        and pending['entries'][-1]['reply'] is None
                        and pending['entries'][-1]['saved'] == h.N + 48, 'unknown head changed')
                consumed = [message(events), message(events)]
                require(consumed == ['REPLAYED', 'APPLIED'], 'duplicate effect')
                send(tx, sink, 'UNKNOWN')
                require(tx.inspect() == pending, 'implicit reissue of unknown head')
                pause = service.shutdown(tx, sink)
                snapshot = sink.inspect()
                require(pause == 'AWAITING_SENDER' and snapshot['released'] == 2
                        and not snapshot['closed'] and not snapshot['queued_bytes']
                        and server.is_alive() and worker_proc.is_alive(), 'premature shutdown')
            # Lose the coordinator's in-memory state too. A new sender must explicitly retry.
            with sender(spec) as tx, Consumer(*spec) as sink:
                send(tx, sink, 'COMMITTED', retry_unknown=True)
                require(tx.inspect()['entries'][-1]['reply'] == 'DUPLICATE', 'final receipt')
                require(service.shutdown(tx, sink) == 'CLOSED', 'missing drain barrier')
            stops = [message(replies), message(events)]
            require(stops == ['CLOSED', 'CLOSED'], 'uncoordinated stop')
    with sender(spec) as tx, Consumer(*spec) as sink:
        require(sink.finish(tx) == sink.consume_one() == 'CLOSED', 'non-durable stop')
        final = sink.inspect()
        require(final == dict(snapshot, closed=True) and final['order'] == [0, 1]
                and final['count'] == 2 and final['total'] == sum(raw(0)) + sum(raw(1)),
                'incorrect synthetic effect')
    return dict(steps=steps, crashes=crashes, consumed=consumed, premature=pause,
                stops=stops, final=final, slow_ms=75, attempts=LIMITS.attempts)


def boundaries(root):
    """Check terminal unknowns, cancellation, expiry, worker pauses and post-release death."""
    spec = setup(root/'drain', 2)
    with sender(spec) as tx, Consumer(*spec) as sink:
        addresses = []
        paused = [service.listen(sink, addresses.append, timeout=0.05),
                  service.consume(sink, timeout=0.05)]
        port, = addresses
        require(paused == ['PAUSED', 'PAUSED'] and not sink.inspect()['closed'], 'deadline')
        stage(tx, 0)
        tx.stage(1, None)
        for i, expected in enumerate(['COMMITTED', 'CANCELLED']):
            reply = h.deliver(tx.reserve(i), sink.receiver, h.Codec())
            require(tx.receive(i, reply) == expected, 'drain setup')
        drain = service.shutdown(tx, sink, timeout=0.05)
        require(drain == 'DRAIN_TIMEOUT' and not sink.inspect()['closed'], 'drain deadline')
    released = crash(spec, 'after_release')
    with sender(spec) as tx, Consumer(*spec) as sink:
        require(sink.consume_one() == 'IDLE' and sink.finish(tx) == 'CLOSED', 'post-release replay')
        mixed = sink.inspect()
        require(mixed['cancelled'] == 1 and mixed['order'] == [0], 'CANCEL emitted an effect')

    spec = setup(root/'exhausted', 1, h.Limits(attempts=1))
    with sender(spec) as tx, Consumer(*spec) as sink:
        stage(tx, 0)
        tx.reserve(0)
        before = tx.inspect()
        exhausted = service.send_head(tx, sink, port, retry_unknown=True)
        require(exhausted == 'EXHAUSTED_UNKNOWN' and tx.inspect() == before
                and sink.finish(tx) == 'AWAITING_SENDER', 'exhausted head advanced')

    spec = setup(root/'expired', 1)
    with sender(spec) as tx, Consumer(*spec) as sink:
        stage(tx, 0)
        sink.receiver.timestamp = lambda: 100
        h.deliver(tx.reserve(0), sink.receiver, h.Codec())
        sink.consume_one()
        sink.receiver.timestamp = lambda: 300100
        reply = h.deliver(tx.reserve(0), sink.receiver, h.Codec())
        require(tx.receive(0, reply) == 'UNKNOWN_EXPIRED', 'expired setup')
        before = tx.inspect()
        expired = service.send_head(tx, sink, port, retry_unknown=True)
        require(expired == 'UNKNOWN_EXPIRED' and tx.inspect() == before
                and sink.finish(tx) == 'AWAITING_SENDER', 'expiry silently resolved')
        resolved = tx.resume_expired(0, spec[0]/'rx.sqlite3')
        require(resolved == 'LOCAL_DATA' and sink.finish(tx) == 'CLOSED', 'explicit local recovery')
    return dict(paused=paused, drain=drain, after_release=released, mixed=mixed,
                exhausted=exhausted, expired=expired, explicit=resolved)


def sustained(folder):
    """Exercise receipt pruning, ordered CANCELs and a live slow consumer together."""
    spec = setup(folder, 12)
    ids = [i for i in range(12) if i not in (3, 8)]
    trace, retries = [], []
    with process(spec, 'steady') as (_, replies), process(spec, 'slow') as (_, events):
        port = message(replies)
        with sender(spec) as tx, Consumer(*spec) as sink:
            start = perf_counter_ns()
            for seq in range(12):
                if seq in ids:
                    stage(tx, seq)
                else:
                    tx.stage(seq, None)
                result = service.send_head(tx, sink, port, hook=lambda _: retries.append(seq))
                require(result == ('COMMITTED' if seq in ids else 'CANCELLED'), 'incomplete stream')
                row = tx.inspect()['entries'][-1]
                trace.append([row['seq'], row['epoch'], row['reply']])
            require(service.shutdown(tx, sink) == 'CLOSED', 'slow consumer did not drain')
            require([message(events) for _ in ids] == ['APPLIED']*len(ids)
                    and message(events) == message(replies) == 'CLOSED', 'worker progress')
            elapsed = perf_counter_ns() - start
            final = sink.inspect()
            floor = tx.inspect()['floor']
            require(final['order'] == ids and final['amounts'] == [sum(raw(i)) for i in ids]
                    and final['released'] == len(ids) and final['cancelled'] == 2
                    and final['queued_bytes'] == 0 and floor == 8, 'sustained effects')
    return dict(final=final, reservations=trace, capacity_retries=retries, floor=floor,
                elapsed_ns=elapsed, payload_bytes=len(ids)*h.N, delay_ms=75,
                payload_mib_s=round(len(ids)*h.N*1e9/(2**20*elapsed), 4))


def last_epoch(root):
    """A full mailbox cannot consume the final attempt for unseen DATA."""
    spec = setup(root/'one-attempt', 3, h.Limits(slots=2, attempts=1))
    with process(spec, 'steady') as (_, replies):
        port = message(replies)
        with sender(spec) as tx, Consumer(*spec) as sink:
            stage(tx, 0)
            stage(tx, 1)
            first = service.send_head(tx, sink, port)
            before = tx.inspect()
            saved_epoch = before['entries'][-1]['epoch']
            require(saved_epoch == 0, 'unexpected initial epoch')
            require(first == 'COMMITTED' and sink.inspect()['queued_bytes'] == h.N, 'queue full')
            full = service.send_head(tx, sink, port, timeout=0.25)
            require(full == 'CAPACITY_TIMEOUT' and tx.inspect() == before, 'spent last attempt')
        with sender(spec) as tx, Consumer(*spec) as sink:
            require(tx.inspect() == before and sink.consume_one() == 'APPLIED', 'resume after capacity')
            resumed = service.send_head(tx, sink, port)
            entry = tx.inspect()['entries'][-1]
            require(resumed == 'COMMITTED' and entry['epoch'] == 1 and entry['reply'] == 'ACK',
                    'could not spend preserved attempt')
            tx.stage(2, None)
            cancelled = service.send_head(tx, sink, port)
            require(cancelled == 'CANCELLED' and sink.inspect()['queued_bytes'] == h.N,
                    'CANCEL must bypass capacity')
            require(sink.consume_one() == 'APPLIED' and sink.finish(tx) == message(replies) == 'CLOSED',
                    'one-attempt drain')
            final = sink.inspect()

    # The first unknown is already present in the full mailbox. The second
    # reserved request was never delivered. Only the second needs an empty slot.
    retry = setup(root/'last-retry', 2, h.Limits(slots=2, attempts=2))
    with process(retry, 'steady') as (_, replies):
        port = message(replies)
        with sender(retry) as tx, Consumer(*retry) as sink:
            stage(tx, 0)
            stage(tx, 1)
            h.deliver(tx.reserve(0), sink.receiver, h.Codec())
            require(sink.inspect()['queued_bytes'] == h.N, 'missing committed head')
            require(service.send_head(tx, sink, port, retry_unknown=True) == 'COMMITTED',
                    'duplicate wrongly waited for capacity')
            row = tx.inspect()['entries'][0]
            require(row['reply'] == 'DUPLICATE' and row['epoch'] == 2, 'wrong final ACK')
            tx.reserve(1)
            before = tx.inspect()
            wait = service.send_head(tx, sink, port, timeout=0.25, retry_unknown=True)
            require(wait == 'CAPACITY_TIMEOUT' and before == tx.inspect(), 'spent last retry')
        with sender(retry) as tx, Consumer(*retry) as sink:
            require(tx.inspect() == before and sink.consume_one() == 'APPLIED', 'retry restart')
            require(service.send_head(tx, sink, port) == 'UNKNOWN', 'implicit retry')
            require(service.send_head(tx, sink, port, retry_unknown=True) == 'COMMITTED',
                    'last retry failed')
            last = tx.inspect()['entries'][-1]
            require(last['reply'] == 'ACK' and last['epoch'] == 2, 'wrong retry')
            require(sink.consume_one() == 'APPLIED' and sink.finish(tx) == message(replies) == 'CLOSED',
                    'retry drain')
            retry_final = sink.inspect()
    return dict(first=first, full=full, unspent_epoch=saved_epoch, resumed=resumed,
                cancelled_while_full=cancelled, final=final, retry_wait=wait,
                duplicate=[row['epoch'], row['reply']], retry=[last['epoch'], last['reply']],
                retry_final=retry_final)


def retirement_damage(root):
    """Inject damage after commit, once on first application and once on replay."""
    results = []
    for replay, sql in ((False, 'UPDATE tally SET total=0'), (True, 'DELETE FROM receipts')):
        spec = setup(root/('replay-damage' if replay else 'new-damage'), 1)
        with sender(spec) as tx, Consumer(*spec) as sink:
            stage(tx, 0)
            require(tx.receive(0, h.deliver(tx.reserve(0), sink.receiver, h.Codec())) == 'COMMITTED',
                    'damage setup')
            if replay:
                class Interrupted(Exception):
                    pass

                def interrupt(event):
                    if event == 'after_effect_commit':
                        raise Interrupted()

                try:
                    sink.consume_one(hook=interrupt)
                except Interrupted:
                    require(sink.inspect()['count'] == 1 and sink.inspect()['released'] == 0,
                            'interrupted receipt not pending')
                else:
                    raise RuntimeError('missing interruption')

        def damage(event):
            if event == 'after_effect_commit':
                with closing(sqlite3.connect(spec[0]/'effects.sqlite3')) as db:
                    require(db.execute(sql).rowcount == 1, 'damage failed')
                    db.commit()

        with Consumer(*spec) as sink:
            try:
                sink.consume_one(hook=damage)
            except ValueError as error:
                require(str(error) == 'effect tally or receipt damage', 'unexpected retirement error')
            else:
                raise RuntimeError('retired with damaged evidence')
        try:
            with Consumer(*spec):
                pass
        except ValueError as error:
            require(str(error) == 'effect tally or receipt damage', 'wrong reopen refusal')
        else:
            raise RuntimeError('reopened damaged sink')
        with h.Receiver(spec[0]/'rx.sqlite3', *spec[1:]) as receiver:
            status = receiver.inspect(include_payloads=True)
            head, = status['pending']
            require(head['seq'] == 0 and head['payload'] == raw(0)
                    and status['released'] == 0 and status['queued_bytes'] == h.N,
                    'retired or changed the only payload')
            results.append(dict(replay=replay, released=status['released'],
                                queued_bytes=status['queued_bytes'], reopen='REFUSED',
                                payload_sha256=sha256(head['payload']).hexdigest()))
    return results


def controls(root):
    spec = setup(root/'proof', 1)
    with sender(spec) as tx, Consumer(*spec) as sink:
        stage(tx, 0)
        tx.receive(0, h.deliver(tx.reserve(0), sink.receiver, h.Codec()))
        sink.consume_one()
        require(sink.finish(tx) == 'CLOSED', 'control setup')
    rejected = []
    alternate = (root/'other', *spec[1:])
    provision(*alternate)
    with Consumer(*spec) as sink, sender(alternate) as tx:
        try:
            sink.finish(tx)
        except ValueError:
            rejected.append('wrong sender path')
        else:
            raise RuntimeError('accepted different sender')
    target = root/'missing'
    target.mkdir()
    shutil.copyfile(spec[0]/'rx.sqlite3', target/'rx.sqlite3')
    try:
        with Consumer(target, *spec[1:]):
            pass
    except sqlite3.OperationalError:
        require(not (target/'effects.sqlite3').exists(), 'recreated missing effects')
        rejected.append('missing effect store')
    else:
        raise RuntimeError('accepted missing effect store')
    for name, statement in [
        ('missing receipt', 'DELETE FROM receipts'),
        ('wrong identity', 'UPDATE receipts SET identity=zeroblob(32)'),
        ('changed tally', 'UPDATE tally SET total=0'),
        ('changed effect and tally', 'UPDATE receipts SET amount=1; UPDATE tally SET total=1'),
        ('altered stop', 'UPDATE tally SET closed=0'),
        ('wrong binding', 'UPDATE tally SET pin=zeroblob(32)'),
    ]:
        target = root/name
        shutil.copytree(spec[0], target)
        with closing(sqlite3.connect(target/'effects.sqlite3')) as db:
            db.executescript(statement)
        try:
            with Consumer(target, *spec[1:]):
                pass
        except ValueError:
            rejected.append(name)
        else:
            raise RuntimeError('accepted ' + name)
    return rejected


if __name__ == '__main__':
    require(sys.flags.isolated and sys.flags.dont_write_bytecode, 'use -I -B')
    if SOURCE:
        release = tomllib.loads((ROOT/'pyproject.toml').read_text(encoding='utf8'))['project']['version']
    else:
        require(Path(h.__file__).resolve().is_relative_to(Path(sys.prefix).resolve()), 'install wheel')
        release = version('hive-mailbox')
    with TemporaryDirectory() as temp:
        root = Path(temp)
        result = dict(mode=MODE, version=release, installed=not SOURCE,
                      delivery=delivery(root/'pair'), boundaries=boundaries(root),
                      sustained=sustained(root/'sustained'), refused=controls(root),
                      last_epoch=last_epoch(root), retirement_damage=retirement_damage(root))
    print(json.dumps(result, sort_keys=True))
