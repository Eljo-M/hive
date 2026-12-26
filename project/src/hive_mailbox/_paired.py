"""Opt-in local paired SQLite reconciliation for a finite immutable HIVE stream."""
from hashlib import sha256
from pathlib import Path
from . import _mailbox as rx
from . import _outbox as tx
from .codec import check, N

TABLE = """CREATE TABLE outcomes(
 id INTEGER PRIMARY KEY CHECK(id=1), pin BLOB NOT NULL CHECK(length(pin)=32),
 bits BLOB NOT NULL CHECK(length(bits)=8), seal BLOB NOT NULL CHECK(length(seal)=32)
) STRICT"""
EMPTY = bytes(8)


def binding(config, limits, enrollment, role):
    check(type(enrollment) is bytes and len(enrollment) == 32 and any(enrollment), "paired enrollment")
    return sha256(b"local-retention-22" + role + enrollment + limits.pin(config)).digest()


def encode(pin, mask):
    raw = mask.to_bytes(8, "little")
    return pin, raw, sha256(pin + raw).digest()


def mask_for(db, pin, count, namespace="main"):
    records = db.execute(f"SELECT * FROM {namespace}.outcomes").fetchall()
    check(len(records) == 1 and records[0]["id"] == 1, "missing outcome state")
    r = records[0]
    mask = int.from_bytes(r["bits"], "little")
    check(mask >> count == 0 and (r["pin"], r["bits"], r["seal"]) == encode(pin, mask),
          "outcome identity, seal or horizon")
    return mask


def save(db, pin, mask):
    changed = db.execute("UPDATE outcomes SET pin=?,bits=?,seal=? WHERE id=1", encode(pin, mask))
    check(changed.rowcount == 1, "outcome row")


def create(folder, cfg, limits, enrollment):
    """Fresh pairs only. Never infer or enroll an existing expired history."""
    base = Path(folder)
    pins = [binding(cfg, limits, enrollment, role) for role in (b"T", b"R")]
    base.mkdir()
    for name, pin in zip(("tx", "rx"), pins):
        path = base / (name + ".sqlite3")
        if name == "tx":
            tx.create(path, cfg, limits)
        else:
            rx.create(path, cfg)
        db = rx.connect(path)
        try:
            db.execute("BEGIN IMMEDIATE")
            db.execute(TABLE)
            db.execute("INSERT INTO outcomes VALUES(1,?,?,?)", encode(pin, 0))
            db.execute("COMMIT")
        finally:
            db.close()


def verified(db, cfg, pin, alias="main"):
    """Verify all inferred operations, including retired entries, in the caller's transaction."""
    check(alias in ("main", "peer") and db.in_transaction, "live snapshot required")
    q = lambda sql: db.execute(sql.replace("@", alias))
    check(q("PRAGMA @.application_id").fetchone()[0] == rx.APPLICATION and
          q("PRAGMA @.user_version").fetchone()[0] == rx.VERSION and
          q("PRAGMA @.journal_mode").fetchone()[0] == "delete" and
          dict(q("SELECT name,sql FROM @.sqlite_schema")) == (rx.SCHEMA | {"outcomes":TABLE}),
          "receiver schema")
    states = list(q("SELECT * FROM @.state"))
    check(len(states) == 1 and states[0]["id"] == 1 and states[0]["pin"] == cfg.pin,
          "receiver binding")
    s = states[0]
    n, floor = s["next_id"], s["floor"]
    check(0 <= floor <= n <= len(cfg.expected) and n-floor <= cfg.window, "receiver frontier")
    bits = mask_for(db, pin, n, alias)
    ops = bytes(rx.DATA if bits & (1 << i) else rx.CANCEL for i in range(n))
    data = [i for i, op in enumerate(ops) if op == rx.DATA]
    check(s["applied"] == len(data) and s["cancelled"] == n-len(data)
          and 0 <= s["released"] <= len(data), "outcome counts")
    heads = [rx.ZERO]
    for i, op in enumerate(ops):
        heads.append(rx.chain(heads[-1], i, op, cfg.expected[i] if op == rx.DATA else rx.ZERO))
    check(heads[floor] == s["anchor"] and heads[n] == s["head"], "history disagreement")
    entries = list(q("SELECT * FROM @.receipts ORDER BY seq"))
    check([r["seq"] for r in entries] == list(range(floor, n)), "receipt range")
    prior = 0
    for r in entries:
        i = r["seq"]
        check(r["op"] == ops[i] and r["identity"] == (cfg.expected[i] if ops[i] == rx.DATA else rx.ZERO)
              and prior <= r["accepted"] <= s["watermark"], "receipt mismatch")
        prior = r["accepted"]
    mail = list(q("SELECT * FROM @.mail ORDER BY seq"))
    check([r["seq"] for r in mail] == data[s["released"]:] and len(mail)*N <= cfg.capacity,
          "mail order")
    for r in mail:
        check(len(r["payload"]) == N and sha256(r["payload"]).digest() == r["identity"] ==
              cfg.expected[r["seq"]], "mail payload")
    return s, ops, bits


class Receiver(rx.Mailbox):
    def __init__(self, path, cfg, limits, enrollment, *, timestamp=rx.wall_ms):
        self.pin = binding(cfg, limits, enrollment, b"R")
        self.cfg, self.timestamp = cfg, timestamp
        self.db = rx.connect(path)
        try:
            self.inspect()
        except BaseException:
            self.db.close()
            raise

    def _state(self):
        return dict(verified(self.db, self.cfg, self.pin)[0])

    def apply(self, request, decoder, hook=rx.nothing):
        def progress(point):
            if point == "after_state":
                # The base transaction has advanced next_id, still prior to COMMIT.
                bits = mask_for(self.db, self.pin, request.seq)
                if request.op == rx.DATA:
                    bits |= 1 << request.seq
                save(self.db, self.pin, bits)
                hook("after_bit")
            if point == "before_commit":
                verified(self.db, self.cfg, self.pin)
            hook(point)
        return super().apply(request, decoder, progress)


class Sender(tx.Outbox):
    schema = tx.SCHEMA | {"outcomes":TABLE}

    def __init__(self, path, cfg, limits, enrollment):
        self.expected_peer = Path(path).resolve().with_name("rx.sqlite3")
        self.local_pin = binding(cfg, limits, enrollment, b"T")
        self.peer_pin = binding(cfg, limits, enrollment, b"R")
        super().__init__(path, cfg, limits)

    def _retired_outcomes(self, control):
        return mask_for(self.db, self.local_pin, control["cursor"])

    def reconcile(self, seq, packet, receiver_path, *, hook=rx.nothing):
        """Require the exact stored EXPIRED packet and lock both current stores.
        No offline bitmap, imported receipt or synthesized success is accepted.
        """
        self._seq(seq)
        tx.single_frame(packet, reply=True)
        return self._resolve(seq, receiver_path, packet=packet, hook=hook)

    def resume_expired(self, seq, receiver_path, *, hook=rx.nothing):
        """Recover after the EXPIRED reply was committed but its in-memory copy was lost.

        Only use the sender's audited durable receipt. A fresh attempt, a missing
        reply or a receiver that advanced beyond this exact boundary cannot resolve.
        """
        self._seq(seq)
        return self._resolve(seq, receiver_path, packet=None, hook=hook)

    def _resolve(self, seq, receiver_path, *, packet, hook):
        check(Path(receiver_path).resolve() == self.expected_peer, "wrong receiver path")
        db = self.db
        db.execute("ATTACH DATABASE ? AS peer", (self.expected_peer.as_uri()+"?mode=rw",))
        try:
            with self._change("resolve", hook) as (c, rows, answers, _, _):
                self._audit(deep=True)
                # _audit binds the stored envelope to stream, sequence, operation,
                # epoch and identity under the same lock as the receiver checks.
                check(seq in rows and answers[seq] == "EXPIRED" and
                      (packet is None or rows[seq]["reply"] == packet),
                      "current expired reply required")
                row = rows[seq]
                mask = self._retired_outcomes(c)
                check([r[0] for r in db.execute("PRAGMA peer.integrity_check")] == ["ok"], "peer integrity")
                state, ops, _ = verified(db, self.config, self.peer_pin, "peer")
                end = seq + 1
                check(state["floor"] == state["next_id"] == end, "unmatched live boundary")
                check(ops == c["prefix"][:seq] + bytes([row["op"]]), "operation history conflict")
                if c["cursor"] == end and mask & (1 << seq):
                    return "ALREADY_RECONCILED"
                check(c["cursor"] == seq and row["epoch"] > 0, "not the current head")
                floor = max(0, end-self.limits.retain)
                db.execute("UPDATE items SET wire=x'' WHERE seq=?", (seq,))
                hook("after_clear")
                db.execute("UPDATE control SET cursor=?,floor=?,prefix=? WHERE id=1", (end, floor, ops))
                db.execute("DELETE FROM items WHERE seq < ?", (floor,))
                save(db, self.local_pin, mask | (1 << seq))
                hook("after_marker")
            return "LOCAL_DATA" if row["op"] == rx.DATA else "LOCAL_CANCEL"
        finally:
            db.execute("DETACH DATABASE peer")
