"""Cooperating local workers with bounded waits and explicit unknown outcomes."""
import socket
from time import monotonic, sleep

from ._mailbox import DATA, nothing
from .codec import Codec, check
from .loopback import exchange, serve_one


def _deadline(seconds):
    check(type(seconds) in (int, float) and 0 < seconds <= 3600, 'timeout must be in (0, 3600]')
    return monotonic() + seconds


def _pause(end):
    sleep(min(0.025, max(0, end-monotonic())))


def send_head(sender, consumer, port, *, timeout=10, retry_unknown=False, hook=nothing):
    """Resolve at most one staged head. Wait on confirmed capacity, never infer success.

    An attempt without a durable reply requires an explicit retry_unknown=True.
    Each network attempt uses a new epoch. Re-enter with the same stores to resume.
    """
    end = _deadline(timeout)
    check(type(port) is int and 1 <= port <= 65535 and type(retry_unknown) is bool, 'port or retry')
    check(sender.expected_peer == consumer.folder/'rx.sqlite3'
          and sender.peer_pin == consumer.receiver.pin, 'different sender')
    while True:
        tx = sender.inspect()
        if not tx['pending']:
            return 'IDLE'
        seq = tx['cursor']
        row = tx['entries'][seq-tx['floor']]
        if row['reply'] == 'EXPIRED':
            return 'UNKNOWN_EXPIRED'
        if row['reply'] not in (None, 'CAPACITY'):
            return 'BLOCKED'
        uncertain = row['epoch'] > 0 and row['reply'] is None
        if row['epoch'] >= sender.limits.attempts:
            return 'EXHAUSTED_UNKNOWN' if uncertain else 'EXHAUSTED'
        if uncertain and not retry_unknown:
            return 'UNKNOWN'
        # A capacity refusal consumes a durable epoch. Protect the last one
        # even if this head has never yet received a CAPACITY reply. A lost
        # ACK for an already accepted head must still be retried on a full
        # mailbox, since that duplicate does not need another slot.
        last_attempt = row['epoch'] + 1 == sender.limits.attempts
        if row['op'] == DATA and (row['reply'] == 'CAPACITY' or last_attempt):
            while True:
                state = consumer.inspect()
                if state['next_id'] > seq or state['queued_bytes'] < sender.config.capacity:
                    break
                if monotonic() >= end:
                    return 'CAPACITY_TIMEOUT'
                _pause(end)
        if monotonic() >= end:
            return 'DEADLINE'
        packet = sender.reserve(seq)
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                left = end - monotonic()
                if left <= 0:
                    return 'UNKNOWN'
                sock.settimeout(left)
                sock.connect(('127.0.0.1', port))
                left = end - monotonic()
                if left <= 0:
                    return 'UNKNOWN'
                reply = exchange(sock, packet, timeout=left)
        except (EOFError, OSError, ValueError):
            return 'UNKNOWN'
        result = sender.receive(seq, reply)
        if result != 'RETRY':
            return result
        hook('capacity')


def shutdown(sender, consumer, *, timeout=10):
    """Wait for the consumer to drain, without retiring or resolving work on its behalf."""
    end = _deadline(timeout)
    while True:
        result = consumer.finish(sender)
        if result != 'AWAITING_CONSUMER':
            return result
        if monotonic() >= end:
            return 'DRAIN_TIMEOUT'
        _pause(end)


def listen(consumer, ready, *, timeout=60, hook=nothing):
    """Keep accepting retries until a verified close marker or an explicit pause."""
    end = _deadline(timeout)
    codec = Codec()
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
        server.bind(('127.0.0.1', 0))
        server.listen(1)
        ready(server.getsockname()[1])
        while not consumer.inspect()['closed']:
            left = end - monotonic()
            if left <= 0:
                return 'PAUSED'
            server.settimeout(min(0.05, left))
            try:
                peer, _ = server.accept()
            except TimeoutError:
                continue
            with peer:
                left = end - monotonic()
                if left <= 0:
                    return 'PAUSED'
                try:
                    serve_one(peer, consumer.receiver, codec, timeout=min(10, left), hook=hook)
                except (EOFError, ConnectionError, TimeoutError):
                    # The sender may have missed a successful commit. Stay available.
                    continue
    return 'CLOSED'


def consume(consumer, *, timeout=60, hook=nothing):
    """Run one consumer worker. A timeout pauses work without publishing closure."""
    end = _deadline(timeout)
    while monotonic() < end:
        status = consumer.consume_one(hook=hook)
        if status == 'CLOSED':
            return status
        if status == 'IDLE':
            _pause(end)
        else:
            hook(status)
    return 'PAUSED'
