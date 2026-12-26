"""A finite local consumer with one repeat-safe effect and a durable drain barrier.

Only the synthetic byte tally and its receipt share a transaction. Arbitrary
external callbacks do not have this guarantee. Use one active consumer.
"""
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path

from . import _mailbox as rx, _paired as paired
from .codec import N, check


SCHEMA = {
    'receipts': """CREATE TABLE receipts(
        seq INTEGER PRIMARY KEY CHECK(seq BETWEEN 0 AND 63),
        identity BLOB NOT NULL CHECK(length(identity)=32),
        amount INTEGER NOT NULL CHECK(amount BETWEEN 0 AND 66846720)
    ) STRICT""",
    'tally': """CREATE TABLE tally(
        id INTEGER PRIMARY KEY CHECK(id=1),
        pin BLOB NOT NULL CHECK(length(pin)=32),
        count INTEGER NOT NULL CHECK(count BETWEEN 0 AND 64),
        total INTEGER NOT NULL CHECK(total>=0),
        closed INTEGER NOT NULL CHECK(closed IN (0,1)),
        seal BLOB NOT NULL CHECK(length(seal)=32)
    ) STRICT"""
}


def _seal(pin, rows, terminal=None):
    digest = sha256(pin)
    for seq, identity, amount in rows:
        digest.update(bytes([seq]) + identity + amount.to_bytes(8, 'big'))
    digest.update(b'open' if terminal is None else b'closed' + terminal)
    return digest.digest()


def provision(folder, config, limits, enrollment):
    """Create all three stores once, in a new directory. Never adopt an existing pair."""
    pin = paired.binding(config, limits, enrollment, b'E')
    paired.create(folder, config, limits, enrollment)
    path = Path(folder)/'effects.sqlite3'
    with path.open('xb'):
        pass
    db = rx.connect(path)
    try:
        db.execute('BEGIN IMMEDIATE')
        for sql in SCHEMA.values():
            db.execute(sql)
        db.execute('INSERT INTO tally VALUES(1,?,0,0,0,?)', (pin, _seal(pin, [])))
        db.execute('COMMIT')
    finally:
        db.close()


class Consumer:
    """One connection per worker. The receiver and tally remain separate databases."""

    def __init__(self, folder, config, limits, enrollment):
        self.folder = Path(folder).resolve()
        self.pin = paired.binding(config, limits, enrollment, b'E')
        self.receiver = paired.Receiver(self.folder/'rx.sqlite3', config, limits, enrollment)
        self.db = db = self.receiver.db
        try:
            uri = (self.folder/'effects.sqlite3').as_uri() + '?mode=rw'
            db.execute('ATTACH DATABASE ? AS sink', (uri,))
            db.execute('PRAGMA sink.synchronous=FULL')
            check(db.execute('PRAGMA sink.synchronous').fetchone()[0] == 2
                  and db.execute('PRAGMA sink.journal_mode').fetchone()[0] == 'delete'
                  and db.execute('PRAGMA sink.page_size').fetchone()[0] == 4096
                  and db.execute('PRAGMA sink.max_page_count=32').fetchone()[0] == 32
                  and [r[0] for r in db.execute('PRAGMA sink.integrity_check')] == ['ok'],
                  'effect storage requirements')
            self.inspect()
        except BaseException:
            db.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.db.close()

    def _audit(self):
        db, cfg = self.db, self.receiver.cfg
        state, ops, _ = paired.verified(db, cfg, self.receiver.pin)
        check(dict(db.execute('SELECT name,sql FROM sink.sqlite_schema')) == SCHEMA,
              'effect schema')
        totals = list(db.execute('SELECT * FROM sink.tally'))
        check(len(totals) == 1 and totals[0]['id'] == 1 and totals[0]['pin'] == self.pin,
              'effect binding')
        tally = totals[0]
        rows = [tuple(row) for row in db.execute('SELECT * FROM sink.receipts ORDER BY seq')]
        data = [i for i, op in enumerate(ops) if op == rx.DATA]
        released = state['released']
        closed = bool(tally['closed'])
        check(len(rows) in (released, released+1) and len(rows) <= len(data)
              and [(i, identity) for i, identity, _ in rows] ==
                  [(i, cfg.expected[i]) for i in data[:len(rows)]],
              'missing, conflicting or out-of-order effect')
        check(tally['count'] == len(rows) and tally['total'] == sum(r[2] for r in rows)
              and tally['seal'] == _seal(self.pin, rows, ops if closed else None),
              'effect tally or receipt damage')
        check(not closed or (len(ops) == len(cfg.expected) and released == len(data)),
              'premature close')
        return state, ops, rows, tally

    @contextmanager
    def _snapshot(self, *, write=False):
        db = self.db
        db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
        try:
            yield self._audit()
            if write:
                self._audit()
            db.execute('COMMIT')
        except BaseException:
            if db.in_transaction:
                db.execute('ROLLBACK')
            raise

    def inspect(self):
        with self._snapshot() as (state, ops, rows, tally):
            return dict(next_id=len(ops), released=state['released'], applied=state['applied'],
                        cancelled=state['cancelled'], queued_bytes=(state['applied']-state['released'])*N,
                        order=[r[0] for r in rows], amounts=[r[2] for r in rows],
                        count=tally['count'], total=tally['total'], closed=bool(tally['closed']))

    def consume_one(self, *, hook=rx.nothing):
        """Commit the oldest effect and receipt together, then retire its mailbox row."""
        with self._snapshot(write=True) as (state, _, rows, tally):
            head = self.db.execute('SELECT * FROM main.mail ORDER BY seq LIMIT 1').fetchone()
            if head is None:
                return 'CLOSED' if tally['closed'] else 'IDLE'
            seq, identity, payload = tuple(head)
            receipt = seq, identity, sum(payload)
            repeated = len(rows) > state['released']
            if repeated:
                check(rows[-1] == receipt, 'pending effect disagrees with payload')
            else:
                self.db.execute('INSERT INTO sink.receipts VALUES(?,?,?)', receipt)
                self.db.execute('UPDATE sink.tally SET count=count+1, total=total+?, seal=? WHERE id=1',
                                (receipt[2], _seal(self.pin, rows + [receipt])))
                hook('before_effect_commit')
        hook('after_effect_commit')
        # A crash in this gap leaves exactly one proved but unreleased head.
        # Re-read both histories under one write lock. A standalone receiver
        # release would only check the payload, not the current effect receipt.
        with self._snapshot(write=True) as (state, _, rows, tally):
            check(not tally['closed'] and len(rows) == state['released'] + 1
                  and rows[-1] == receipt, 'unproved retirement')
            # _audit has checked the payload digests and entire mailbox order.
            # The single pending receipt must still denote its exact oldest row.
            head = self.db.execute(
                'SELECT seq,identity FROM main.mail ORDER BY seq LIMIT 1').fetchone()
            check(head is not None and tuple(head) == (seq, identity), 'wrong retirement head')
            removed = self.db.execute('DELETE FROM main.mail WHERE seq=? AND identity=?',
                                      (seq, identity))
            check(removed.rowcount == 1, 'retirement failed')
            self.db.execute('UPDATE main.state SET released=released+1 WHERE id=1')
        hook('after_release')
        return 'REPLAYED' if repeated else 'APPLIED'

    def finish(self, sender):
        """Publish the stop signal only for a resolved sender and matching drained history."""
        check(sender.expected_peer == self.folder/'rx.sqlite3'
              and sender.peer_pin == self.receiver.pin, 'different sender')
        # A completed sender prefix is immutable. Verify the terminal snapshot first.
        tx = sender.inspect()
        if tx['cursor'] != len(self.receiver.cfg.expected) or tx['pending']:
            return 'AWAITING_SENDER'
        with self._snapshot(write=True) as (state, ops, rows, tally):
            check(ops.hex() == tx['prefix'], 'operation history disagreement')
            if state['released'] != state['applied']:
                return 'AWAITING_CONSUMER'
            if not tally['closed']:
                self.db.execute('UPDATE sink.tally SET closed=1, seal=? WHERE id=1',
                                (_seal(self.pin, rows, ops),))
        return 'CLOSED'
