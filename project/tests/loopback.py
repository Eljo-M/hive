"""Synthetic installed-wheel TCP trials. Never takes a host or a store path."""
from contextlib import contextmanager, ExitStack
from hashlib import sha256, shake_256
from importlib.metadata import version
import json
import multiprocessing as mp
import os
from pathlib import Path
import secrets
import socket
import struct
import sys
from tempfile import TemporaryDirectory
from time import perf_counter_ns, sleep

import numpy as np
import hive_mailbox as h
from hive_mailbox.loopback import exchange, serve_one


HOST = '127.0.0.1'
LIMITS = h.Limits(slots=2, attempts=3)
CODEC = h.Codec()
DELAY_MS = 10
CRASH = 73


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def payload(seq):
    # Deterministic, distinct arbitrary FP16 bits. No numerical conversion.
    return shake_256(b'HIVE TCP fixture v1' + bytes([seq])).digest(262144)


def setup(folder, count):
    expected = tuple(sha256(payload(i)).digest() for i in range(count))
    cfg = h.Config(secrets.token_bytes(16), expected, capacity=2*h.N, ttl_ms=300_000)
    enrollment = secrets.token_bytes(32)
    h.create_pair(folder, cfg, LIMITS, enrollment)
    require(not (folder/'rx.sqlite3').samefile(folder/'tx.sqlite3'), 'shared database')
    return cfg, enrollment


@contextmanager
def listener():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
        server.settimeout(20)
        server.bind((HOST, 0))
        server.listen(1)
        yield server


def dial(port):
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.settimeout(10)
        sock.connect((HOST, port))
        return sock
    except BaseException:
        sock.close()
        raise


def check_mode():
    require(Path(h.__file__).resolve().is_relative_to(Path(sys.prefix).resolve()), 'install wheel')
    require(sys.flags.isolated and sys.flags.dont_write_bytecode, 'use -I -B')
    return 'optimized' if sys.flags.optimize else 'normal'


def receiver_worker(path, cfg, enrollment, phase, pipe):
    def lose_reply(event):
        if phase == 'crash' and event == 'before_ack':
            os._exit(CRASH)  # deliver has committed. No reply bytes have been sent.

    consumed = []
    digest = sha256()
    statuses = []
    peak = 0
    with pipe, listener() as server, h.Receiver(path, cfg, LIMITS, enrollment) as rx:
        def consume(snapshot):
            item = snapshot['pending'][0]
            seq = len(consumed)
            require(item['seq'] == seq and item['payload'] == payload(seq), 'payload or order')
            rx.release(seq, cfg.expected[seq])
            digest.update(item['payload'])
            consumed.append(item['seq'])

        state = rx.inspect(include_payloads=True)
        restarted = int(phase == 'resume')
        require(state['applied'] == state['next_id'] == len(state['pending']) == restarted
                and state['released'] == 0, 'unexpected startup state')
        if restarted:
            item, = state['pending']
            receipt, = state['receipts']
            require(item['seq'] == 0 and item['payload'] == payload(0) and receipt['epoch'] == 1,
                    'lost committed receipt or payload')
        pipe.send((server.getsockname()[1], os.getpid(), state['applied'], check_mode()))
        while state['next_id'] < len(cfg.expected):
            peer, _ = server.accept()
            with peer:
                status = serve_one(peer, rx, CODEC, hook=lose_reply)
            statuses.append(status)
            state = rx.inspect(include_payloads=True)
            peak = max(peak, state['queued_bytes'])
            require(peak <= cfg.capacity, 'capacity exceeded')
            if phase == 'steady':
                require(status == 'ACK', 'unexpected steady reply')
                consume(state)
            elif status == 'CAPACITY':
                require(state['queued_bytes'] == cfg.capacity, 'premature backpressure')
                # Keep the queue full after returning CAPACITY. Delay the next accept.
                sleep(DELAY_MS / 1000)
                consume(state)
            else:
                require(status in ('ACK', 'DUPLICATE'), 'unexpected recovery reply')
        state = rx.inspect(include_payloads=True)
        while state['pending']:
            consume(state)
            state = rx.inspect(include_payloads=True)
        pipe.send(dict(statuses=statuses, peak_bytes=peak, order=consumed,
                       payload_sha256=digest.hexdigest(), applied=state['applied'],
                       released=state['released'], remaining=state['queued_bytes']))


def message(pipe):
    require(pipe.poll(30), 'receiver report timeout')
    return pipe.recv()


@contextmanager
def receiver(path, cfg, enrollment, phase):
    ctx = mp.get_context('spawn')
    output, child = ctx.Pipe(duplex=False)
    process = ctx.Process(target=receiver_worker, args=(path, cfg, enrollment, phase, child))
    with output:
        process.start()
        child.close()
        try:
            port, pid, applied, mode = message(output)
            require(pid == process.pid and pid != os.getpid() and mode == check_mode(),
                    'wrong receiver process or interpreter mode')
            yield port, applied, output, process
            process.join(20)
            require(process.exitcode == (CRASH if phase == 'crash' else 0), 'receiver exit')
        finally:
            if process.is_alive():
                process.kill()
                process.join(10)
            process.close()


def trial(folder, count, pressure):
    cfg, enrollment = setup(folder, count)
    frames = []
    digest = sha256()
    for seq in range(count):
        raw = payload(seq)
        digest.update(raw)
        k, v = np.frombuffer(raw, dtype='<f2').reshape((2, *h.SHAPE))
        frames.append(CODEC.encode(k, v, seq, compress=False))

    replies, samples, attempts = [], [], []
    request_bytes = reply_bytes = 0
    restart = None
    with ExitStack() as stack:
        def start(phase):
            return stack.enter_context(receiver(folder/'rx.sqlite3', cfg, enrollment, phase))

        tx = stack.enter_context(h.Sender(folder/'tx.sqlite3', cfg, LIMITS, enrollment))
        port, initial, output, process = start('crash' if pressure else 'steady')
        require(initial == 0, 'nonempty receiver')
        begin = perf_counter_ns()
        for seq, wire in enumerate(frames):
            t0 = perf_counter_ns()
            require(tx.stage(seq, wire) == 'STAGED', 'admission')
            while True:
                packet = tx.reserve(seq)
                request = h.read_request(packet)
                require(request.seq == seq and request.wire == wire, 'retry changed bytes')
                attempts.append([request.seq, request.epoch])
                request_bytes += len(packet)
                try:
                    with dial(port) as sock:
                        reply = exchange(sock, packet)
                except (EOFError, ConnectionResetError):
                    require(pressure and attempts == [[0, 1]], 'unexpected disconnect')
                    process.join(20)
                    require(process.exitcode == CRASH, 'wrong crash boundary')
                    pending = tx.inspect()
                    row, = pending['entries']
                    require(pending['cursor'] == 0 and row['epoch'] == 1 and row['reply'] is None
                            and row['saved'] == len(wire), 'lost pending request')
                    port, applied, output, process = start('resume')
                    restart = dict(exit=CRASH, sender_cursor=pending['cursor'],
                                   receiver_applied=applied, pending_epoch=row['epoch'])
                    continue
                reply_bytes += len(reply)
                result = tx.receive(seq, reply)
                replies.append(result)
                if result == 'COMMITTED':
                    break
                require(result == 'RETRY' and tx.inspect()['cursor'] == seq, 'premature progress')
            samples.append(perf_counter_ns() - t0)
        rx = message(output)
        elapsed = perf_counter_ns() - begin
        final = tx.inspect()

    statuses = ['ACK'] * count
    if pressure:
        statuses = ['DUPLICATE', 'ACK'] + ['CAPACITY', 'ACK'] * (count - 2)
    expected = [[seq, epoch] for seq in range(count)
                for epoch in ((1, 2) if pressure and seq != 1 else (1,))]
    require(attempts == expected and rx['peak_bytes'] == (cfg.capacity if pressure else h.N),
            'attempt epochs or peak queue')
    require(rx['statuses'] == statuses and replies == [
        'RETRY' if status == 'CAPACITY' else 'COMMITTED' for status in statuses],
        'unexpected retry trace')
    require(rx['payload_sha256'] == digest.hexdigest() and rx['order'] == list(range(count))
            and rx['applied'] == rx['released'] == final['cursor'] == count
            and rx['remaining'] == final['queued_bytes'] == final['pending'] == 0
            and final['locally_confirmed'] == [], 'incomplete trial')
    ordered = sorted(samples)
    return dict(receiver=rx, sender_cursor=final['cursor'], sender_remaining=final['queued_bytes'],
                request_bytes=request_bytes, reply_bytes=reply_bytes, attempts=attempts,
                decisions=replies, restart=restart, delay_ms=DELAY_MS if pressure else 0,
                elapsed_ns=elapsed, stage_to_commit_ns=samples, payload_bytes=count*h.N,
                p50_ns=ordered[(count-1)//2], p95_ns=ordered[(95*count-1)//100],
                payload_mib_s=round(count*h.N*1e9/(2**20*elapsed), 4))


def controls(folder):
    """Send small, malformed records over real sockets. An error must not advance either store."""
    cfg, enrollment = setup(folder, 2)
    refused = []
    with h.Sender(folder/'tx.sqlite3', cfg, LIMITS, enrollment) as tx, \
         h.Receiver(folder/'rx.sqlite3', cfg, LIMITS, enrollment) as rx, listener() as server:
        tx.stage(0, None)
        tx.stage(1, None)
        first = tx.reserve(0)

        def reject(name, action, exception=ValueError):
            before = tx.inspect(), rx.inspect()
            try:
                action()
            except exception:
                require(before == (tx.inspect(), rx.inspect()), name + ' changed state')
                refused.append(name)
                return
            raise RuntimeError('accepted ' + name)

        def malformed(data, *, request=None, stall=False):
            with dial(server.getsockname()[1]) as writer:
                peer, _ = server.accept()
                with peer:
                    writer.sendall(data)
                    if not stall:
                        writer.shutdown(socket.SHUT_WR)
                    if request is None:
                        serve_one(peer, rx, CODEC, timeout=0.05 if stall else 2)
                    else:
                        tx.receive(0, exchange(peer, request, timeout=2))

        reject('issue past pending head', lambda: tx.reserve(1))
        reject('oversize header', lambda: malformed(first[:12] + struct.pack('!I', 2**32-1)))
        reject('truncated request', lambda: malformed(first[:-1]), EOFError)
        reject('bad request CRC', lambda: malformed(first[:-1] + bytes([first[-1] ^ 1])))
        reject('trailing request', lambda: malformed(first + b'x'))
        reject('missing half-close', lambda: malformed(first, stall=True), TimeoutError)
        late = h.deliver(first, rx, CODEC)
        second = tx.reserve(0)
        valid = h.deliver(second, rx, CODEC)
        reject('stale reply', lambda: malformed(late, request=second))
        reject('truncated reply', lambda: malformed(valid[:-1], request=second), EOFError)
        reject('trailing reply', lambda: malformed(valid+b'x', request=second))
        reject('bad reply CRC', lambda: malformed(valid[:-1]+bytes([valid[-1]^1]), request=second))
        require(tx.receive(0, valid) == 'CANCELLED', 'valid ACK after refusals')
    return refused


if __name__ == '__main__':
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        result = dict(mode=check_mode(), version=version('hive-mailbox'),
                      refused=controls(root/'controls'),
                      steady=trial(root/'steady', 32, False),
                      pressure=trial(root/'pressure', 16, True))
    print(json.dumps(result, allow_nan=False))
