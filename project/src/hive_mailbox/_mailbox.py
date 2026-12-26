"""Bounded durable K/V mailbox. Only the SQLite transaction is the delivery boundary."""
from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
import json
import sqlite3
import time

from .codec import N, MAX_FRAMES, MAX_WIRE, check, integer, digest, fp

DATA, CANCEL = 1, 2
ZERO = bytes(32)
APPLICATION = 0x48443139
VERSION = 1
PAGES = 2048
STATUS = ("ACK","DUPLICATE","CANCELLED","EXPIRED","CONFLICT","GAP","CAPACITY","BAD_WIRE","WRONG_STREAM")
CLOCK_MAX = (1<<63)-1


def valid_hash(v):
    return type(v) is bytes and len(v)==32


def chain(prev, seq, op, identity):
    return sha256(prev+seq.to_bytes(8,"big")+bytes([op])+identity).digest()


@dataclass(frozen=True)
class Config:
    stream: bytes
    expected: tuple
    window: int = 4
    capacity: int = 4*N
    ttl_ms: int = 60000

    def __post_init__(self):
        check(type(self.stream) is bytes and len(self.stream)==16 and any(self.stream)
              and type(self.expected) is tuple and integer(len(self.expected),1,MAX_FRAMES)
              and all(valid_hash(x) and any(x) for x in self.expected)
              and integer(self.window,1,MAX_FRAMES) and integer(self.capacity,N,8*N)
              and self.capacity%N==0 and integer(self.ttl_ms,1,86400000), "invalid mailbox config")

    def serialize(self):
        return json.dumps(dict(stream=self.stream.hex(), expected=[x.hex() for x in self.expected],
                window=self.window, capacity=self.capacity, ttl_ms=self.ttl_ms, n=N),
                sort_keys=True,separators=(",",":"))

    @property
    def pin(self):
        return sha256(self.serialize().encode()).digest()

    @classmethod
    def load(cls,path):
        raw = path.read_text(encoding="utf8")
        o = json.loads(raw)
        cfg = cls(bytes.fromhex(o["stream"]),tuple(bytes.fromhex(x) for x in o["expected"]),
                  o["window"],o["capacity"],o["ttl_ms"])
        check(raw==cfg.serialize(), "noncanonical config")
        return cfg


@dataclass(frozen=True)
class Request:
    stream: bytes
    seq: int
    epoch: int
    op: int
    identity: bytes
    wire: bytes

    def __post_init__(self):
        check(type(self.stream) is bytes and len(self.stream)==16 and integer(self.seq,0,MAX_FRAMES-1)
              and integer(self.epoch,1,(1<<32)-1) and integer(self.op,DATA,CANCEL)
              and type(self.wire) is bytes and valid_hash(self.identity)
              and ((self.op==DATA and 48<len(self.wire)<=MAX_WIRE and any(self.identity))
                   or (self.op==CANCEL and not self.wire and self.identity==ZERO)), "request contract")


STATE = """CREATE TABLE state(
 id INTEGER PRIMARY KEY CHECK(id=1), pin BLOB NOT NULL CHECK(length(pin)=32),
 next_id INTEGER NOT NULL CHECK(next_id BETWEEN 0 AND 64),
 floor INTEGER NOT NULL CHECK(floor BETWEEN 0 AND next_id),
 applied INTEGER NOT NULL CHECK(applied>=0), cancelled INTEGER NOT NULL CHECK(cancelled>=0),
 released INTEGER NOT NULL CHECK(released BETWEEN 0 AND applied),
 watermark INTEGER NOT NULL CHECK(watermark>=0),
 anchor BLOB NOT NULL CHECK(length(anchor)=32), head BLOB NOT NULL CHECK(length(head)=32),
 CHECK(applied + cancelled = next_id)
) STRICT"""
RECEIPTS = """CREATE TABLE receipts(
 seq INTEGER PRIMARY KEY CHECK(seq BETWEEN 0 AND 63), op INTEGER NOT NULL CHECK(op IN (1,2)),
 identity BLOB NOT NULL CHECK(length(identity)=32),
 epoch INTEGER NOT NULL CHECK(epoch BETWEEN 1 AND 4294967295),
 accepted INTEGER NOT NULL CHECK(accepted>=0)
) STRICT"""
MAIL = f"""CREATE TABLE mail(
 seq INTEGER PRIMARY KEY CHECK(seq BETWEEN 0 AND 63),
 identity BLOB NOT NULL CHECK(length(identity)=32),
 payload BLOB NOT NULL CHECK(length(payload)={N})
) STRICT"""
SCHEMA = {"state":STATE, "receipts":RECEIPTS, "mail":MAIL}


def connect(path):
    uri = Path(path).resolve().as_uri()+"?mode=rw"
    db = sqlite3.connect(uri,uri=True,isolation_level=None,timeout=3)
    db.row_factory = sqlite3.Row
    try:
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA cache_size=32")
        db.execute("PRAGMA cache_spill=ON")
        check(db.execute("PRAGMA synchronous").fetchone()[0]==2
              and db.execute("PRAGMA journal_mode").fetchone()[0]=="delete"
              and db.execute("PRAGMA page_size").fetchone()[0]==4096
              and db.execute(f"PRAGMA max_page_count={PAGES}").fetchone()[0]==PAGES,
              "SQLite storage requirements")
        return db
    except BaseException:
        db.close()
        raise


def create(path,cfg):
    """Explicitly create a new database. An open never recreates missing state."""
    check(type(cfg) is Config,"expected Config")
    with Path(path).open("xb"):
        pass
    db = connect(path)
    try:
        db.execute("BEGIN IMMEDIATE")
        db.execute(f"PRAGMA application_id={APPLICATION}")
        db.execute(f"PRAGMA user_version={VERSION}")
        for ddl in SCHEMA.values():
            db.execute(ddl)
        db.execute("INSERT INTO state VALUES(1,?,0,0,0,0,0,0,?,?)",(cfg.pin,ZERO,ZERO))
        db.execute("COMMIT")
    finally:
        db.close()


def wall_ms():
    return time.time_ns() // 1_000_000


def nothing(_):
    pass


class Mailbox:
    def __init__(self,path,cfg,*,timestamp=wall_ms):
        check(type(cfg) is Config,"expected Config")
        self.cfg, self.timestamp = cfg,timestamp
        self.db = db = connect(path)
        try:
            check(db.execute("PRAGMA application_id").fetchone()[0]==APPLICATION
                  and db.execute("PRAGMA user_version").fetchone()[0]==VERSION
                  and dict(db.execute("SELECT name,sql FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%'"))==SCHEMA,
                  "incompatible schema")
            self.inspect()
        except BaseException:
            db.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self,*_):
        self.db.close()

    def _state(self):
        row = self.db.execute("SELECT * FROM state WHERE id=1").fetchone()
        check(row is not None and row["pin"]==self.cfg.pin, "mailbox identity mismatch")
        return dict(row)

    def inspect(self,*,include_payloads=False):
        """Rebuild retained chain and byte counts directly from stored bytes."""
        db,cfg = self.db,self.cfg
        db.execute("BEGIN")
        try:
            check([row[0] for row in db.execute("PRAGMA integrity_check")]==["ok"],"SQLite consistency")
            s = self._state()
            head = s["anchor"]
            check(s["next_id"]<=len(cfg.expected)
                  and s["next_id"]-s["floor"]<=cfg.window and (s["floor"] or head==ZERO), "horizon")
            rows = []
            prev = 0
            for r in db.execute("SELECT * FROM receipts ORDER BY seq"):
                i = r["seq"]
                check(i==s["floor"]+len(rows) and i<s["next_id"] and prev<=r["accepted"]<=s["watermark"]
                      and r["identity"]==(cfg.expected[i] if r["op"]==DATA else ZERO), "bad receipt")
                prev = r["accepted"]
                head = chain(head,i,r["op"],r["identity"])
                rows.append(dict(r)|{"identity":r["identity"].hex()})
            check(head==s["head"] and len(rows)==s["next_id"]-s["floor"],"receipt chain")
            pending = []
            for r in db.execute("SELECT * FROM mail ORDER BY seq"):
                i = r["seq"]
                check(i<s["next_id"] and len(r["payload"])==N and
                      sha256(r["payload"]).digest()==r["identity"]==cfg.expected[i] and
                      (i<s["floor"] or rows[i-s["floor"]]["op"]==DATA), "bad mailbox data")
                entry = dict(seq=i,identity=r["identity"].hex())
                if include_payloads:
                    entry["payload"] = r["payload"]
                pending.append(entry)
            check(len(pending)==s["applied"]-s["released"] and len(pending)*N<=cfg.capacity, "capacity")
            for k in ("head","anchor","pin"):
                s[k] = s[k].hex()
            s.update(receipts=rows, pending=pending, queued_bytes=len(pending)*N,
                     database_bytes=db.execute("PRAGMA page_count").fetchone()[0]*4096)
            return s
        finally:
            db.execute("ROLLBACK")

    def release(self,seq,identity):
        """A consumer may retire the exact oldest row after it has finished reading."""
        check(integer(seq) and valid_hash(identity),"release identity")
        db = self.db
        db.execute("BEGIN IMMEDIATE")
        try:
            self._state()
            row = db.execute("SELECT seq,identity,payload FROM mail ORDER BY seq LIMIT 1").fetchone()
            check(row is not None and seq==row["seq"] and row["identity"]==identity
                  and sha256(row["payload"]).digest()==identity, "wrong or retired row")
            db.execute("DELETE FROM mail WHERE seq=?",(seq,))
            db.execute("UPDATE state SET released=released+1 WHERE id=1")
            db.execute("COMMIT")
        except BaseException:
            if db.in_transaction:
                db.execute("ROLLBACK")
            raise

    def _prune(self,s,now):
        """Only a prefix may expire. The persisted floor forbids later resurrection."""
        db = self.db
        while s["floor"] < s["next_id"]:
            i = s["floor"]
            r = db.execute("SELECT * FROM receipts WHERE seq=?",(i,)).fetchone()
            check(r is not None, "receipt gap")
            if s["next_id"]-i <= self.cfg.window and now-r["accepted"] < self.cfg.ttl_ms:
                break
            s["anchor"] = chain(s["anchor"],i,r["op"],r["identity"])
            db.execute("DELETE FROM receipts WHERE seq=?",(i,))
            s["floor"] += 1

    def apply(self,request,decoder,hook=nothing):
        """All unsuccessful requests leave application contents and next_id alone.

        TTL maintenance may advance the receipt floor even on a rejected request.
        """
        check(type(request) is Request,"request type")
        r,cfg,db = request,self.cfg,self.db
        if r.stream!=cfg.stream:
            return "WRONG_STREAM"
        i = r.seq
        if i>=len(cfg.expected):
            return "GAP"
        if r.op == DATA:
            try:
                k,v = decoder.decode(r.wire,i)
            except fp.FastPathError:
                return "BAD_WIRE"
            if digest(k,v)!=r.identity:
                return "CONFLICT"
            payload = k.tobytes()+v.tobytes()
            check(len(payload)==N,"decoded bytes")
        hook("after_decode")
        db.execute("BEGIN IMMEDIATE")
        try:
            s = self._state()
            stamp = self.timestamp()
            check(integer(stamp,0,CLOCK_MAX),"receiver clock")
            now = max(s["watermark"],stamp)
            before = s["floor"]
            self._prune(s,now)
            if i < s["floor"]:
                status = "EXPIRED"
            elif i < s["next_id"]:
                prev = db.execute("SELECT * FROM receipts WHERE seq=?",(i,)).fetchone()
                check(prev is not None,"missing receipt")
                status = ("CONFLICT" if (prev["op"]!=r.op or prev["identity"]!=r.identity)
                          else "DUPLICATE" if r.op==DATA else "CANCELLED")
            elif i > s["next_id"]:
                status = "GAP"
            elif r.op==DATA and r.identity!=cfg.expected[i]:
                status = "CONFLICT"
            elif r.op==DATA and (s["applied"]-s["released"]+1)*N>cfg.capacity:
                status = "CAPACITY"
            else:
                if r.op==DATA:
                    db.execute("INSERT INTO mail VALUES(?,?,?)",(i,r.identity,payload))
                    s["applied"] += 1
                    status = "ACK"
                else:
                    s["cancelled"] += 1
                    status = "CANCELLED"
                hook("after_payload")
                s["head"] = chain(s["head"],i,r.op,r.identity)
                s["next_id"] += 1
                db.execute("UPDATE state SET applied=?,cancelled=?,head=?,next_id=? WHERE id=1",
                           (s["applied"],s["cancelled"],s["head"],s["next_id"]))
                hook("after_state")
                db.execute("INSERT INTO receipts VALUES(?,?,?,?,?)",(i,r.op,r.identity,r.epoch,now))
                self._prune(s,now)
            if before!=s["floor"] or now!=s["watermark"]:
                db.execute("UPDATE state SET floor=?,anchor=?,watermark=? WHERE id=1",
                           (s["floor"],s["anchor"],now))
            hook("before_commit")
            db.execute("COMMIT")
            hook("after_commit")
            return status
        except BaseException:
            if db.in_transaction:
                db.execute("ROLLBACK")
            raise
