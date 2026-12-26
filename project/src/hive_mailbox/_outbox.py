"""A finite HD19 outbox backed by a single local SQLite database.

A sequence has exactly one admitted operation and byte representation.
Only the front of the queue is issued. Before the immutable HLF1 request can
be returned, its epoch is committed. A reply for any other epoch is stale.
No operation in this module contacts a network or applies a downstream effect.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
import json

from .codec import Codec, MAX_FRAMES, MAX_WIRE, N, check, digest, integer
from ._mailbox import CANCEL, DATA, ZERO, Config, Request, connect, nothing
from ._frame import encode_hlf1, HDR_LEN, CRC_LEN
from . import _rpc as rpc

APPLICATION = 0x484F3230
VERSION = 1
ACK_BYTES = rpc.REPLY_LEN + HDR_LEN + CRC_LEN
MAX_EPOCH = (1 << 32) - 1
SUCCESS = ('ACK', 'DUPLICATE', 'CANCELLED')
RETRY = 'CAPACITY'
EMPTY_HASH = sha256(b'').digest()

# The compact committed prefix is at most 64 bytes. Full reply details only
# survive within the configured retention window. Pending frames never age out.
SCHEMA = {
    'control': """CREATE TABLE control(
      id INTEGER PRIMARY KEY CHECK(id=1),
      pin BLOB NOT NULL CHECK(length(pin)=32),
      cursor INTEGER NOT NULL CHECK(cursor BETWEEN 0 AND 64),
      tail INTEGER NOT NULL CHECK(tail BETWEEN cursor AND 64),
      floor INTEGER NOT NULL CHECK(floor BETWEEN 0 AND cursor),
      prefix BLOB NOT NULL CHECK(length(prefix)=cursor),
      seal BLOB NOT NULL CHECK(length(seal)=32)
    ) STRICT""",
    'items': f"""CREATE TABLE items(
      seq INTEGER PRIMARY KEY CHECK(seq BETWEEN 0 AND 63),
      op INTEGER NOT NULL CHECK(op IN (1,2)),
      identity BLOB NOT NULL CHECK(length(identity)=32),
      wire BLOB NOT NULL CHECK(length(wire)<={MAX_WIRE}),
      size INTEGER NOT NULL CHECK(size BETWEEN 0 AND {MAX_WIRE}),
      wire_hash BLOB NOT NULL CHECK(length(wire_hash)=32),
      epoch INTEGER NOT NULL CHECK(epoch BETWEEN 0 AND {MAX_EPOCH}),
      reply BLOB NOT NULL CHECK(length(reply) IN (0,{ACK_BYTES}))
    ) STRICT"""
}


def canonical(value):
    return json.dumps(value, separators=(',', ':'), sort_keys=True, allow_nan=False).encode('ascii')


@dataclass(frozen=True)
class Limits:
    slots: int = 4
    budget: int = 4 * N
    retain: int = 4
    attempts: int = 32

    def __post_init__(self):
        check(integer(self.slots, 1, MAX_FRAMES) and integer(self.budget, 49, 8 * MAX_WIRE)
              and integer(self.retain, 1, MAX_FRAMES) and integer(self.attempts, 1, MAX_EPOCH),
              'invalid outbox limits')

    def pin(self, config):
        return sha256(canonical(['HO20', config.pin.hex(), self.slots, self.budget,
                                 self.retain, self.attempts])).digest()


def single_frame(record, *, reply):
    """Each offline exchange starts a fresh HLF1 channel with serial zero."""
    if reply:
        valid = type(record) is bytes and len(record) == ACK_BYTES
    else:
        valid = (type(record) is bytes and
                 rpc.PREFIX.size + rpc.HLF_OVERHEAD <= len(record) <= rpc.REQUEST_MAX + rpc.HLF_OVERHEAD)
    check(valid, 'invalid envelope extent')
    body = record[HDR_LEN:-CRC_LEN]
    check(encode_hlf1(0, body) == record, 'invalid HLF1 record')
    return body


def read_request(record):
    return rpc.parse_request(single_frame(record, reply=False))


def deliver(record, mailbox, codec, hook=nothing):
    """Apply one verified request and return the HD19 acknowledgment envelope."""
    request = read_request(record)
    status = mailbox.apply(request, codec, hook=hook)
    # Timing fields are unused and set to zero in this correctness-only adapter.
    reply = encode_hlf1(0, rpc.reply_body(request, status, 0, 0))
    hook('before_ack')
    return reply


@dataclass(frozen=True)
class Address:
    """HD19 acknowledgment fields remain available after clearing the full wire."""
    stream: bytes
    seq: int
    epoch: int
    op: int
    identity: bytes


def address(config, row):
    return Address(config.stream, row['seq'], row['epoch'], row['op'], row['identity'])


def status(config, row, packet):
    return rpc.parse_reply(single_frame(packet, reply=True), address(config, row)).status


def commitment(control, entries):
    """Detect accidental metadata and payload damage. No external trust anchor."""
    return sha256(canonical([control['pin'].hex(), control['cursor'], control['tail'],
                             control['floor'], control['prefix'].hex(),
                             [[r['seq'], r['op'], r['identity'].hex(), r['size'],
                               r['wire_hash'].hex(), sha256(r['wire']).hexdigest(),
                               r['epoch'], r['reply'].hex()] for r in entries]])).digest()


def validate_args(config, limits):
    check(type(config) is Config and type(limits) is Limits, 'config and limits required')


def create(path, config, limits=Limits()):
    """Explicit exclusive creation. Normal opening never recreates missing state."""
    validate_args(config, limits)
    with Path(path).open('xb'):
        pass
    db = connect(path)
    try:
        db.execute('BEGIN IMMEDIATE')
        db.execute(f'PRAGMA application_id={APPLICATION}')
        db.execute(f'PRAGMA user_version={VERSION}')
        for sql in SCHEMA.values():
            db.execute(sql)
        ctl = dict(pin=limits.pin(config), cursor=0, tail=0, floor=0, prefix=b'')
        db.execute("INSERT INTO control VALUES(1,?,0,0,0,x'',?)", (ctl['pin'], commitment(ctl, [])))
        db.execute('COMMIT')
    finally:
        db.close()


class Full(ValueError):
    """A request cannot fit without displacing pending data."""


class Stopped(ValueError):
    """An unresolved outcome, inconsistent peer or exhausted attempt budget needs review."""


class Outbox:
    """One connection per worker. BEGIN IMMEDIATE serializes all state transitions."""
    def __init__(self, path, config, limits=Limits()):
        validate_args(config, limits)
        self.config, self.limits = config, limits
        self.pin = limits.pin(config)
        self.codec = Codec()
        self.db = connect(path)
        try:
            self.inspect()
        except BaseException:
            self.db.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.db.close()

    def _decode(self, seq, wire):
        check(type(wire) is bytes and 48 < len(wire) <= MAX_WIRE, 'immutable HVFP frame required')
        k, v = self.codec.decode(wire, seq)
        identity = digest(k, v)
        check(identity == self.config.expected[seq], 'unexpected K/V identity')
        return identity

    schema = SCHEMA

    def _retired_outcomes(self, control):
        return 0

    def _audit(self, *, deep=False, sealed=True):
        db = self.db
        check(db.execute('PRAGMA application_id').fetchone()[0] == APPLICATION and
              db.execute('PRAGMA user_version').fetchone()[0] == VERSION and
              dict(db.execute('SELECT name,sql FROM sqlite_schema')) == self.schema, 'outbox schema')
        if deep:
            check([r[0] for r in db.execute('PRAGMA integrity_check')] == ['ok'], 'SQLite integrity')
        controls = list(db.execute('SELECT * FROM control'))
        check(len(controls) == 1, 'missing control')
        c = controls[0]
        i, tail, floor = c['cursor'], c['tail'], c['floor']
        check(c['id'] == 1 and c['pin'] == self.pin and 0 <= i <= tail <= len(self.config.expected)
              and floor == max(0, i - self.limits.retain) and tail - i <= self.limits.slots
              and len(c['prefix']) == i and all(op in (DATA, CANCEL) for op in c['prefix']),
              'outbox horizon, prefix or binding')
        rows = list(db.execute('SELECT * FROM items ORDER BY seq'))
        check([r['seq'] for r in rows] == list(range(floor, tail)), 'noncontiguous outbox')
        calculated = commitment(c, rows)
        check(not sealed or calculated == c['seal'], 'outbox content mismatch')
        used = 0
        answers = {}
        resolved = self._retired_outcomes(c)
        for r in rows:
            seq, op, epoch = r['seq'], r['op'], r['epoch']
            check(op in (DATA, CANCEL) and r['identity'] ==
                  (self.config.expected[seq] if op == DATA else ZERO), 'item identity')
            check((op == DATA and 48 < r['size'] <= MAX_WIRE)
                  or (op == CANCEL and r['size'] == 0 and r['wire_hash'] == EMPTY_HASH),
                  'wire metadata')
            check(0 <= epoch <= self.limits.attempts and (seq <= i or epoch == 0)
                  and (not r['reply'] or epoch > 0), 'attempt state')
            ack = status(self.config, r, r['reply']) if r['reply'] else None
            answers[seq] = ack
            if seq < i:
                accepted = ack == 'EXPIRED' if resolved & (1 << seq) else ack in SUCCESS
                check(not r['wire'] and accepted and c['prefix'][seq] == op,
                      'inconsistent completed item')
            else:
                check(ack not in SUCCESS and len(r['wire']) == r['size'] and
                      sha256(r['wire']).digest() == r['wire_hash'], 'inconsistent pending item')
                if deep and op == DATA:
                    self._decode(seq, r['wire'])
                used += len(r['wire'])
        check(used <= self.limits.budget, 'byte budget')
        return c, {r['seq']: r for r in rows}, answers, used, calculated

    def inspect(self):
        self.db.execute('BEGIN')
        try:
            c, rows, answers, used, _ = self._audit(deep=True)
            i = c['cursor']
            mask = self._retired_outcomes(c)
            return dict(pin=self.pin.hex(), cursor=i, tail=c['tail'], floor=c['floor'],
                        locally_confirmed=[s for s in range(i) if mask & (1 << s)],
                        applied=c['prefix'].count(DATA), cancelled=c['prefix'].count(CANCEL),
                        queued_bytes=used, pending=c['tail'] - i, prefix=c['prefix'].hex(),
                        entries=[dict(seq=r['seq'], op=r['op'], epoch=r['epoch'],
                                      identity=r['identity'].hex(), wire_hash=r['wire_hash'].hex(),
                                      size=r['size'], saved=len(r['wire']), reply=answers[r['seq']],
                                      local_resolution=('LOCAL_DATA' if r['op'] == DATA else 'LOCAL_CANCEL')
                                      if mask & (1 << r['seq']) else None)
                                 for r in rows.values()],
                        database_bytes=self.db.execute('PRAGMA page_count').fetchone()[0] * 4096)
        finally:
            self.db.execute('ROLLBACK')

    @contextmanager
    def _change(self, action, hook):
        db = self.db
        db.execute('BEGIN IMMEDIATE')
        try:
            current = self._audit()
            yield current
            seal = self._audit(sealed=False)[-1]
            db.execute('UPDATE control SET seal=? WHERE id=1', (seal,))
            hook(action + '_before_commit')
            db.execute('COMMIT')
            hook(action + '_after_commit')
        except BaseException:
            if db.in_transaction:
                db.execute('ROLLBACK')
            raise

    def _seq(self, seq):
        check(integer(seq, 0, len(self.config.expected) - 1), 'sequence outside stream')

    def stage(self, seq, wire, *, hook=nothing):
        """Admit a contiguous DATA frame or choose CANCEL with None, once."""
        self._seq(seq)
        if wire is None:
            wire, op, identity = b'', CANCEL, ZERO
        else:
            op, identity = DATA, self._decode(seq, wire)
        fingerprint = sha256(wire).digest()
        with self._change('stage', hook) as (c, rows, answers, used, _):
            check(seq >= c['floor'], 'retired sequence')
            if seq < c['tail']:
                r = rows[seq]
                check((op, identity, len(wire), fingerprint) ==
                      (r['op'], r['identity'], r['size'], r['wire_hash']) and
                      (seq < c['cursor'] or wire == r['wire']), 'immutable request conflict')
                return 'RETAINED' if seq < c['cursor'] else 'PENDING'
            check(seq == c['tail'], 'noncontiguous admission')
            if answers.get(c['cursor']) not in (None, RETRY):
                raise Stopped('head requires reconciliation')
            if c['tail'] - c['cursor'] >= self.limits.slots or used + len(wire) > self.limits.budget:
                raise Full('pending slot or byte budget')
            self.db.execute("INSERT INTO items VALUES(?,?,?,?,?,?,0,x'')",
                            (seq, op, identity, wire, len(wire), fingerprint))
            hook('stage_after_insert')
            self.db.execute('UPDATE control SET tail=tail+1 WHERE id=1')
        return 'STAGED'

    def reserve(self, seq, *, hook=nothing):
        """Commit the next epoch before releasing the corresponding request bytes."""
        self._seq(seq)
        with self._change('reserve', hook) as (c, rows, answers, _, _):
            check(seq == c['cursor'] and seq < c['tail'], 'only a pending head may be issued')
            r = rows[seq]
            if answers[seq] not in (None, RETRY):
                raise Stopped('head requires reconciliation')
            if r['epoch'] >= self.limits.attempts:
                raise Stopped('attempts exhausted, outcome remains unresolved')
            if r['op'] == DATA:
                self._decode(seq, r['wire'])
            epoch = r['epoch'] + 1
            self.db.execute("UPDATE items SET epoch=?,reply=x'' WHERE seq=?", (epoch, seq))
            hook('reserve_after_epoch')
            request = Request(self.config.stream, seq, epoch, r['op'], r['identity'], r['wire'])
            record = encode_hlf1(0, rpc.request_body(request))
        return record

    def receive(self, seq, packet, *, hook=nothing):
        """Only a matching committed epoch can advance the resolved prefix."""
        self._seq(seq)
        # Validate the outer size, serial and checksum before taking a write lock.
        single_frame(packet, reply=True)
        with self._change('record', hook) as (c, rows, answers, _, _):
            check(seq in rows and rows[seq]['epoch'] > 0, 'unknown or unissued attempt')
            r = rows[seq]
            ack = status(self.config, r, packet)
            old = answers[seq]
            if old is not None:
                check(old == ack or (old in SUCCESS and ack in SUCCESS), 'contradictory attempt reply')
                return 'ALREADY_RECORDED'
            check(seq == c['cursor'], 'reply for noncurrent sequence')
            self.db.execute('UPDATE items SET reply=? WHERE seq=?', (packet, seq))
            hook('record_after_reply')
            if ack in SUCCESS:
                cursor = seq + 1
                floor = max(0, cursor - self.limits.retain)
                self.db.execute("UPDATE items SET wire=x'' WHERE seq=?", (seq,))
                hook('record_after_clear')
                self.db.execute('UPDATE control SET cursor=?,floor=?,prefix=? WHERE id=1',
                                (cursor, floor, c['prefix'] + bytes([r['op']])))
                self.db.execute('DELETE FROM items WHERE seq < ?', (floor,))
                hook('record_after_progress')
        if ack in SUCCESS:
            return 'COMMITTED' if r['op'] == DATA else 'CANCELLED'
        if ack == RETRY:
            return 'RETRY'
        return 'UNKNOWN_EXPIRED' if ack == 'EXPIRED' else 'BLOCKED'
