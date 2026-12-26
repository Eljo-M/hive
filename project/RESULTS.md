# HIVE 0.26.0rc2 delivery results

## Final attempts and interrupted retirement

The previous worker could spend its only attempt on a full mailbox. The new one-attempt trial filled the sole slot, timed out at epoch zero on the next DATA, reopened, drained the head and delivered the second DATA at epoch one. A CANCEL advanced while the slot was still occupied. A separate final-retry trial distinguished an accepted request missing its reply from an unsent reservation. The first recovered `DUPLICATE` on a full mailbox. The second waited without spending its final epoch, then returned `ACK` after drain and an explicit retry.

Two disposable stores received a controlled interruption between effect commit and payload retirement. On a first application the test changed the tally. On a replay it deleted the pending receipt. In each case the worker refused retirement and a new consumer refused to open. Independent receiver inspection confirmed zero releases and an exact 262,144-byte payload still queued. The [installed process tests](tests/pipeline.py) retain both cases.

The [0.26.0rc1 inventory](evidence/rc1/manifest.json) and its [first](evidence/rc1/local.json) and [second](evidence/rc1/repeat.json) builds remain separate from these results.

## Three processes and a durable consumer

Each installed-wheel replay used a supervisor with the sender, a TCP listener and an independent consumer. The consumer counted each accepted payload and added its byte values to a durable SQLite tally. A one-slot mailbox limited queued raw data to 256 KiB.

1. The first payload filled the queue. Two capacity waits timed out with the next head still at epoch one.
2. A consumer exit before SQL commit left zero effects. Another exit after commit left exactly one receipt and an unreleased row. The restarted worker verified that receipt and released the row without repeating the increment.
3. The receiver committed the second payload at epoch two but dropped the final reply. The consumer drained both rows. The sender still had an unknown outcome. Both workers stayed alive and the shutdown request returned `AWAITING_SENDER`.
4. After reopening the sender, an explicit epoch-three retry returned `DUPLICATE`. Both workers observed the durable close marker. Reopening preserved two receipts and the exact total of 66,869,922.

A separate exit after release left an empty mailbox and one effect. Other tests kept exhaustion and expiry unresolved until the appropriate operator action, checked pauses and drain timeouts, and rejected eight mismatched or damaged states.

The longer trial ran 12 positions with 10 DATA and two CANCEL operations. The consumer delayed each release by 75 ms. Every run retained ten receipts in order and a final tally of 334,070,123. The sender had already pruned the first eight entries. Elapsed time includes fixture construction, staging, delivery, the consumer's delay, durable shutdown and both worker reports. It excludes process startup and teardown. The number of capacity retries depends on scheduling.

| Build | Mode | Capacity retries | Elapsed s | Payload MiB/s |
|---|---|---:|---:|---:|
| Run 1 | Normal | 9 | 1.497 | 1.6695 |
| Run 1 | Optimized | 9 | 1.446 | 1.7287 |
| Run 2 | Normal | 9 | 1.421 | 1.7593 |
| Run 2 | Optimized | 9 | 1.593 | 1.5691 |

The [consumer guide](CONSUMER.md) describes the transaction boundaries and limits. The tally is a synthetic SQLite effect. These results do not establish repeat safety for an arbitrary downstream service.

## Two-process mailbox trials

Two offline builds produced the same wheel hash. In each build, each Python mode delivered **48 payloads across two trials**. Both streams start at sequence zero, so the pressure trial reuses the first 16 fixtures. The receiver checked every 256 KiB payload byte for byte before release. All trials ended with equal cursors and empty queues. The sender ran in one process and the receiver in a separate process, each using its own SQLite file.

| Build | Mode | Trial | Payloads | Elapsed s | Payload MiB/s | p50 ms | p95 ms |
|---|---|---|---:|---:|---:|---:|---:|
| 1 | Normal | Steady | 32 | 1.210 | 6.6094 | 33.941 | 48.789 |
| 1 | Normal | Pressure | 16 | 1.616 | 2.4753 | 72.403 | 509.581 |
| 1 | Optimized | Steady | 32 | 1.286 | 6.2199 | 41.810 | 54.878 |
| 1 | Optimized | Pressure | 16 | 1.801 | 2.2214 | 73.145 | 699.260 |
| 2 | Normal | Steady | 32 | 1.290 | 6.2002 | 41.714 | 54.331 |
| 2 | Normal | Pressure | 16 | 1.278 | 3.1303 | 60.946 | 370.408 |
| 2 | Optimized | Steady | 32 | 1.303 | 6.1392 | 42.485 | 56.484 |
| 2 | Optimized | Pressure | 16 | 1.779 | 2.2481 | 66.786 | 682.066 |

Latency starts at staging and ends when the sender durably records success. Throughput also includes final consumer drain. The pressure trial includes the receiver restart in the first sample. With 16 samples its nearest-rank p95 is the maximum. These are individual runs on Windows AMD64, CPython 3.12.14, SQLite 3.53.1 and NumPy 2.3.5. Host load, local storage and startup costs affect these values. The two modes check correctness with and without Python assertions. These observations do not establish a speed advantage.

## Recovery trace

1. The receiver committed sequence 0 at epoch 1 and exited before sending any reply bytes. The sender still had its pending request and cursor 0.
2. The new receiver reopened one committed receipt and the matching 262,144-byte payload. The sender reserved epoch 2. The receiver replied `DUPLICATE` and the sender advanced once.
3. Sequence 1 filled the second slot. Sequences 2 through 15 each encountered `CAPACITY`, then succeeded after the oldest item was released. Under the scripted 10 ms delay the mailbox peaked at 524,288 bytes.
4. The sender made 31 requests and received 30 replies. The receiver applied and released 16 items in exact sequence order. This result covers a committed mailbox on one trusted host. External side effects and power-loss behavior remain outside the test.

## What happens when the very last reply disappears?

The [final acknowledgment test](final_ack/README.md) first fills the mailbox. After coordinated drain, a second message commits and its reply is suppressed. The consumer releases the final payload before the sender retries. The listener stays available and returns DUPLICATE from its receipt. Both parties advance to two and each payload is released once. The [two runs](final_ack/results.json) exercised the adjacent source tree. The application must coordinate capacity and completion.

## Reproduce

Use the [offline prerequisites and measurement definitions](OPERATIONS.md#read-the-loopback-evidence). The output path must be new and outside this directory.

```text
python -I -B -S check_release.py
python -I -B -S tests/evidence.py
python -I -B -S tests/consumer_evidence.py
python -I -B replay.py --report ../hive-replay.json
python -I -B -S check_release.py --report ../hive-replay.json
```

The [first build](evidence/local.json) and [repeat build](evidence/repeat.json) reports include per-sequence nanoseconds, application bytes sent and received, retry epochs, consumer order, payload digests, rejection controls and the wheel hash. The first build also ran the [predecessor test](OPERATIONS.md#evidence-and-attribution) using a separate pinned archive.
