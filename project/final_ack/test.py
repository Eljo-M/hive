"""Local two-thread trial of the adjacent HIVE source tree. Synthetic stores only."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import secrets
import socket
import sys
from tempfile import TemporaryDirectory
from threading import Event

if not (sys.flags.isolated and sys.flags.dont_write_bytecode):
    raise SystemExit("Run with python -I -B final_ack/test.py")
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
import numpy as np
import hive_mailbox as h
from hive_mailbox.loopback import exchange, serve_one

HOST = "127.0.0.1"
WAIT = 10


def require(ok, why):
    if not ok:
        raise RuntimeError(why)


class DropLastReply(Exception):
    pass


def drop(event):
    if event == "before_ack":
        raise DropLastReply


def run(folder):
    codec = h.Codec()
    frames, raw, identities = [], [], []
    for seq in range(2):
        k = np.full(h.SHAPE, seq + 1, dtype="<f2")
        v = np.full(h.SHAPE, -seq - 1, dtype="<f2")
        frames.append(codec.encode(k, v, seq, compress=False))
        raw.append(k.tobytes() + v.tobytes())
        identities.append(h.digest(k, v))
    cfg = h.Config(secrets.token_bytes(16), tuple(identities), capacity=h.N, ttl_ms=300000)
    limits = h.Limits(attempts=3)
    enrollment = secrets.token_bytes(32)
    h.create_pair(folder, cfg, limits, enrollment)
    room, drained, confirmed, release_first = (Event() for _ in range(4))
    attempts, replies, consumed = [], [], []

    def consume(rx, seq):
        item, = rx.inspect(include_payloads=True)["pending"]
        require(item["seq"] == seq and item["payload"] == raw[seq], "delivery mismatch")
        rx.release(seq, identities[seq])
        consumed.append(seq)

    def serve():
        with h.Receiver(folder / "rx.sqlite3", cfg, limits, enrollment) as rx:
            for expected in ("ACK", "CAPACITY", "DROPPED", "DUPLICATE"):
                peer, _ = listener.accept()
                with peer:
                    if expected == "DROPPED":
                        try:
                            serve_one(peer, rx, h.Codec(), hook=drop)
                        except DropLastReply:
                            result = "DROPPED"
                        else:
                            raise RuntimeError("did not suppress final reply")
                    else:
                        result = serve_one(peer, rx, h.Codec())
                require(result == expected, "unexpected receiver status")
                replies.append(result)
                if result == "CAPACITY":
                    require(release_first.wait(WAIT), "sender missed backpressure")
                    consume(rx, 0)
                    room.set()
                if result == "DROPPED":
                    require(rx.inspect()["next_id"] == 2, "missing final commit")
                    consume(rx, 1)
                    drained.set()
            require(confirmed.wait(WAIT), "missing sender confirmation")
            state = rx.inspect()
            require(state["applied"] == state["released"] == state["next_id"] == 2
                    and state["queued_bytes"] == 0 and not state["pending"]
                    and [(r["seq"], r["epoch"]) for r in state["receipts"]] == [(0, 1), (1, 2)],
                    "duplicate changed committed work")
            return state["next_id"]

    def send(seq):
        packet = tx.reserve(seq)
        request = h.read_request(packet)
        require(request.wire == frames[seq], "retry changed frame")
        attempts.append([seq, request.epoch])
        with socket.create_connection(address, timeout=WAIT) as client:
            reply = exchange(client, packet)
        return tx.receive(seq, reply)

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.settimeout(WAIT)
        listener.bind((HOST, 0))
        listener.listen(1)
        address = listener.getsockname()
        with h.Sender(folder / "tx.sqlite3", cfg, limits, enrollment) as tx, \
                ThreadPoolExecutor(max_workers=1) as pool:
            worker = pool.submit(serve)
            tx.stage(0, frames[0])
            require(send(0) == "COMMITTED", "first commit")
            tx.stage(1, frames[1])
            require(send(1) == "RETRY", "expected capacity response")
            release_first.set()
            require(room.wait(WAIT), "no receiver capacity")
            try:
                send(1)
            except (EOFError, ConnectionResetError):
                pass
            else:
                raise RuntimeError("expected disconnect on final request")
            require(drained.wait(WAIT), "final payload was not consumed")
            pending = tx.inspect()
            row = pending["entries"][-1]
            require(pending["cursor"] == 1 and pending["pending"] == 1
                    and row["epoch"] == 2 and row["reply"] is None
                    and row["saved"] == len(frames[1]), "lost sender head")
            require(send(1) == "COMMITTED", "final retry failed")
            done = tx.inspect()
            require(done["cursor"] == 2 and done["queued_bytes"] == done["pending"] == 0
                    and done["entries"][-1]["reply"] == "DUPLICATE", "sender incomplete")
            confirmed.set()
            receiver_cursor = worker.result(timeout=WAIT)
    require(attempts == [[0, 1], [1, 1], [1, 2], [1, 3]] and consumed == [0, 1],
            "wrong reservation or release order")
    return dict(attempts=attempts, outcomes=replies, released=consumed,
                sender_cursor=done["cursor"], receiver_cursor=receiver_cursor,
                mode="optimized" if sys.flags.optimize else "normal")


if __name__ == "__main__":
    scratch = Path.cwd().resolve()
    if scratch.is_relative_to(ROOT):
        scratch = ROOT.parent
    with TemporaryDirectory(prefix="hive-final-", dir=scratch) as tmp:
        result = run(Path(tmp) / "pair")
    print(json.dumps(result, sort_keys=True))
