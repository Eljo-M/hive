# HIVE Mailbox

HIVE transfers a fixed sequence of transformer key/value tensors between two local SQLite stores. A sender commits a request before returning its bytes. The receiver commits accepted DATA to a bounded mailbox before acknowledging it. The sender can retry a lost reply or stop safely on a conflicting history.

The optional TCP adapter passes these same records between trusted processes on one machine. The [recorded trials](OPERATIONS.md#read-the-loopback-evidence) include a receiver exit after commit, an ordered retry, and a consumer that repeatedly fills the mailbox. The [durable consumer](CONSUMER.md) demonstrates a repeat-safe byte tally in a third SQLite store. The listener and consumer stay available until the sender confirms the final reply and every accepted payload has a receipt.

## Try a complete local exchange

Install the package as described in OPERATIONS.md. This example uses a disposable directory and a synthetic 256 KiB K/V pair.

```python
from pathlib import Path
import secrets
import tempfile
import numpy as np
import hive_mailbox as h

k = np.ones(h.SHAPE, dtype="<f2")
v = np.zeros_like(k)
identity = h.digest(k, v)
cfg = h.Config(secrets.token_bytes(16), (identity,))
limits = h.Limits()
enrollment = secrets.token_bytes(32)
codec = h.Codec()

with tempfile.TemporaryDirectory() as tmp:
    pair = Path(tmp) / "demo"
    h.create_pair(pair, cfg, limits, enrollment)
    with h.Sender(pair/"tx.sqlite3", cfg, limits, enrollment) as tx, \
         h.Receiver(pair/"rx.sqlite3", cfg, limits, enrollment) as rx:
        tx.stage(0, codec.encode(k, v, 0, compress=True))
        reply = h.deliver(tx.reserve(0), rx, codec)
        print(tx.receive(0, reply))
        item, = rx.inspect(include_payloads=True)["pending"]
        if item["payload"] != k.tobytes() + v.tobytes():
            raise RuntimeError("payload mismatch")
        rx.release(0, identity)
```

Expect `COMMITTED`. Register one to 64 ordered identities. Each K and V must be a C-contiguous little-endian NumPy FP16 array of shape `(4, 256, 64)`. Use `tx.stage(i, None)` to choose CANCEL before admitting DATA for that sequence. An accepted operation cannot be replaced. The receipts and payload queue have separate retention rules.

## Exchange across processes

Both processes use the original enrollment and configuration. The sender opens only `tx.sqlite3`. The receiver opens only `rx.sqlite3`. Give each attempt a fresh TCP connection on `127.0.0.1`. With a staged head and a connected client socket, the sender runs the following.

```python
from hive_mailbox.loopback import exchange

with client:
    packet = tx.reserve(seq)
    reply = exchange(client, packet, timeout=10)
    outcome = tx.receive(seq, reply)
```

The receiving process accepts the connection and serves one request.

```python
from hive_mailbox.loopback import serve_one

peer, _ = listener.accept()
with peer:
    status = serve_one(peer, rx, codec, timeout=10)
```

Each side shuts down its write half after one record. Set separate timeouts for connecting and accepting. A disconnect can leave the receiver ahead of the sender. Inspect the head and reserve a fresh epoch for a retry. See [tests/loopback.py](tests/loopback.py) for a runnable example with process startup, recovery and bounded consumption.

## Recover a lost reply

The consumer protects the last DATA attempt while the mailbox is full. A duplicate can still recover a missing acknowledgment without a free slot. Before retiring a payload the worker rechecks its receipt and tally in the same transaction that removes the queued bytes. If the check fails, preserve all three databases and investigate before resuming. See [consumer recovery](CONSUMER.md#handle-interruptions).

If the receiver has retired a receipt, `tx.receive` returns `UNKNOWN_EXPIRED`. If the sender crashes after persisting that reply, the original caller may lose its in-memory packet. Reopen the same pair with its original configuration and enrollment. Inspect the pending head and call `tx.resume_expired(i, pair/"rx.sqlite3")`. It checks the stored envelope, replays the operation history and locks both stores for the transition. A local confirmation keeps the original `EXPIRED` evidence and adds `LOCAL_DATA` or `LOCAL_CANCEL`. Incompatible histories stop without resolving the request.

## Verify and replay

```text
python -I -B -S check_release.py
python -I -B replay.py
```

The first command uses only the standard library and opens no sockets. The second needs the preinstalled dependencies in [OPERATIONS.md](OPERATIONS.md). It builds a disposable wheel offline and exercises both local recovery and loopback TCP in normal and optimized Python. The tests use synthetic tensors and ephemeral ports.

With a plain pair, delivery ends at the SQLite mailbox. The optional consumer adds a durable receipt for one specific synthetic effect. External services still need their own idempotency. The transport has no authentication or encryption. Use only on a trusted host. The included MIT license credits Eljo Mustafaj.
