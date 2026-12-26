# HIVE deployment and recovery

## Build and verify locally

The tested environment was CPython 3.12.14 on Windows x64, SQLite 3.53.1 and NumPy 2.3.5. Use a little-endian host, Python 3.11 or newer and SQLite 3.37 or newer with STRICT tables. Other combinations require fresh verification. Supply dependencies and build tools offline. Replay used pip 25.0.1, setuptools 78.1.0 and wheel 0.48.0.

Check the clean source before building. Use a disposable working copy for direct installation because setuptools may write build metadata. Install into a new environment with the stated dependencies already present.

```text
python -I -B -S check_release.py
python -I -B -O -S check_release.py
python -I -B -m pip install --no-index --no-deps --no-build-isolation .
python -I -B tests/installed.py
python -I -B tests/loopback.py
python -I -B tests/pipeline.py
```

Alternatively, run `python -I -B replay.py` on the clean tree. It stages a clean build, creates a temporary virtual environment, reuses the caller's trusted dependency directories through a .pth file, installs only this project from its local wheel and tests both Python modes. Choose an external working directory with `--scratch PATH` and save results with `--report NEW_FILE.json`. The report and build directory must be outside the release. All stores are disposable. The loopback tests require local TCP access on ephemeral ports. They accept no host or deployment database arguments.

## Provision a pair

For the optional durable byte tally, follow [the three-store procedure](CONSUMER.md) before sending any data. Use its provisioning function instead of calling `create_pair` directly. The paired API below remains available for applications that manage their own consumers.

1. Reserve an absent directory on a trusted local filesystem with reliable SQLite locking. The two files must remain siblings named tx.sqlite3 and rx.sqlite3. Allow write access for rollback journals. The connection requires DELETE journal mode, synchronous FULL and 4 KiB pages. Each database is capped at 2,048 pages. Reserve additional space for transaction journals, staging and backups.
2. Generate a fresh 16-byte nonzero stream identifier and independent 32-byte nonzero enrollment. Preserve both outside the pair. Never reuse enrollment across independent histories. Record the exact ordered expected digests, capacity, TTL, receipt window and sender limits. `Config.serialize()` gives the canonical config string. Store the limits and enrollment separately in protected storage.
3. Call `create_pair` once before traffic. Creation spans two files. If provisioning is interrupted, quarantine the partial pair and create another with new identifiers. Opening a missing database never silently recreates it. Validate both stores with `inspect()` before accepting requests. Use one connection per worker and context managers for lifetime.
4. Stage only contiguous IDs starting at zero. Each sequence commits to either its exact original bytes or CANCEL. Re-encoding identical tensors with different compression can change the byte representation. Persist the original frame when external retries of admission are possible. The digest is SHA-256 over the raw K bytes followed by V bytes. No numerical changes or type conversions are made. Payloads may include arbitrary FP16 bits.

| Setting | Supported range | Default |
|---|---|---|
| Config.expected | 1 to 64 digests | required |
| Config.capacity | 1 to 8 whole 262,144-byte payloads | 4 payloads |
| Config.window | 1 to 64 receiver receipts | 4 |
| Config.ttl_ms | 1 to 86,400,000 ms | 60,000 |
| Limits.slots | 1 to 64 pending requests | 4 |
| Limits.budget | 49 to 2,097,536 wire bytes | 1,048,576 |
| Limits.retain | 1 to 64 completed sender entries | 4 |
| Limits.attempts | 1 to 4,294,967,295 attempts per head | 32 |

Size the sender byte budget for up to 262,192 bytes per uncompressed frame. Queue capacity and sender slots are independent. Pending requests never age out. The persisted receiver time watermark prevents clock rollback from reviving expired receipts. A forward clock jump can expire receipts early.

## Operate and recover

Inspect the sender head before reserving work. Each reservation consumes an attempt and persists the next epoch before releasing request bytes. Deliver with the same paired receiver. Forward only a matching reply to `receive`. The local envelope verifies framing, checksum, stream, sequence, operation, epoch and identity. Use one issuer per stream to avoid wasting attempts on races.

| Outcome | Operator action |
|---|---|
| COMMITTED or CANCELLED | Continue to the next sequence. |
| ALREADY_RECORDED | Inspect the stored outcome. A repeated negative receipt remains negative. |
| RETRY | Relieve capacity by finishing the oldest payload, then reserve a new attempt. |
| No reply | Reopen and inspect. If the head is unresolved and retryable, reserve a fresh attempt. |
| UNKNOWN_EXPIRED | Keep both stores. Use reconcile with the exact original reply or resume_expired after caller restart. |
| LOCAL_DATA, LOCAL_CANCEL or ALREADY_RECONCILED | Check the local marker and stored EXPIRED receipt. Continue from the current cursor. |
| BLOCKED, exhausted attempts, disagreement or corruption | Stop issuing work, preserve evidence and investigate before any new stream. |

Local recovery opens the sibling in read-write mode, takes an immediate transaction and validates both histories. It requires the receiver's floor and next sequence to equal the expired sequence plus one. It verifies the expected operation prefix, chain and remaining mailbox bytes. An advanced peer, missing receipt or contradictory operation cannot be resolved this way. The sender preserves a local confirmation bitmap through retention. A pruned receipt cannot be resubmitted to resolve again.

Read pending receiver items in order. Call `release(seq, identity)` only after the oldest exact payload has been handled. A crash after an external effect and before release can replay that effect. Use an idempotency key derived from stream, sequence and digest, or coordinate the consumer's own durable record. A sender confirmation says nothing about downstream consumption.

## Use the loopback adapter

The optional `hive_mailbox.loopback` module takes already connected IPv4 stream sockets. Both endpoints must be `127.0.0.1`. Bind the listener to that exact address and close each connection on success or failure. Keep the host and both processes trusted. A local process with access to the socket can impersonate an endpoint. Enrollment binds the database history and does not authenticate the TCP peer.

Send one HLF1 record at serial zero per direction, ending each with a TCP write shutdown. The reader checks the 16-byte header and bounded length before allocating the body. A complete request can be up to 262,277 bytes. The reply is 102 bytes. A trailing byte, short read, wrong serial or bad checksum rejects the record. `exchange` checks the reply against the issued packet. `Sender.receive` checks the persisted head and epoch again before advancing the cursor.

The `timeout` argument is a shared socket I/O deadline in seconds, greater than zero and at most 3,600. Its default is 10. It does not interrupt a running SQLite call. A failed write, timeout or malformed reply may follow a successful receiver commit. Close the socket, inspect the sender, and retry only a pending, retryable head with a new epoch. A `RETRY` due to capacity calls for relieving the oldest payload before another attempt. Stop on exhausted attempts, conflict or expiry. Local expiry reconciliation is a separate, explicit operator path involving both databases.

## Read the loopback evidence

[evidence/local.json](evidence/local.json) records the installed wheel hash and two interpreter modes. Each entry under `loopback` uses a sender and a separately spawned receiver with distinct SQLite files. The control pipe carries startup information and a final report. All transfer records and acknowledgments use TCP. Each synthetic pair contains 262,144 bytes generated with SHAKE-256 from a fixed label and the sequence number. The codec carries arbitrary FP16 bits without compression. The consumer checks each full payload before releasing the oldest row.

| Trial per mode | Data | What to verify |
|---|---|---|
| `steady` | 32 pairs, 8 MiB | 32 reservations and commits. The receiver releases each before accepting the next. |
| `pressure` | 16 pairs, 4 MiB | 31 reservations, one missing ACK, one duplicate reply and 14 capacity replies. Both stores finish at sequence 16 with zero queued bytes. |

In `pressure`, the receiver exits with code 73 after committing sequence zero and before sending its reply. The sender retains epoch one. A fresh receiver opens the committed file and verifies the retained receipt and payload. The sender reserves epoch two. The receiver returns `DUPLICATE`. Its two-slot queue then fills. Each `CAPACITY` reply is followed by a 10 ms consumer pause and release of one oldest item before the next accept. This controlled schedule tests ordered retries against a 524,288-byte mailbox limit. The limit applies to queued raw payloads. It excludes journals, interpreter memory and socket buffers.

The `stage_to_commit_ns` samples cover admission through the sender's durable positive result, including reservation, connect, transmission, decode, SQLite, retries and any receiver restart. The p50 and p95 values use nearest rank. With 16 observations, p95 is the slowest sample. The throughput denominator runs from the first stage through the final receiver report and sender commit. The numerator counts each useful payload once. Frame setup, initial process startup and teardown are excluded. `request_bytes` and `reply_bytes` count application records with retries and framing, excluding TCP/IP overhead. The summary gives a local synthetic observation and makes no performance guarantee for other storage, networks or inference workloads.

The verifier independently reconstructs the ordered bytes, attempt epochs, acknowledgments, capacity bound, byte counts and timing summaries. Ten additional controls check issuance past a pending head, excessive lengths, damaged or incomplete records, trailing bytes, stale replies and missed write shutdown. These run in disposable stores and compare both states before and after each rejection. See [the measured results](RESULTS.md) for the recorded values.

## Roll back safely

For the three-store pipeline, stop all three roles and preserve the effect database, its journals and the other two stores as one set. An older pair-only client cannot maintain consumer receipts or the closure barrier. Finish the pipeline with a compatible version before moving to a new stream.

Stop new staging and issuers. Close all connections, preserve both current stores and any recovery files as a consistent set, and retain enrollment, configuration and sender limits. Validate the current histories with the pinned version. Revert code only if the prior version supports this exact paired schema and handles all recorded local confirmations. Otherwise keep the working reader available and drain or reconcile the stream before cutover. Never rewind one store, recreate a missing receiver, or start an older backup against live external effects. Rewinding both stores together also requires independent reconciliation with the consumer.

## Evidence and attribution

An additional compatibility replay used the original HIVE-retention-22 package. It created a pair with an expired DATA receipt and a queued CANCEL. This candidate reopened the same pair, recovered the DATA outcome and completed CANCEL. The predecessor then reopened both stores and committed a third message. Both interpreter modes reached sequence cursor 3. This covers one specific transition with the same paired schema and enrollment.

The standard replay is self-contained. To repeat this optional transition with the installed candidate and a trusted local copy of the exact prior archive, run the following commands. The test checks its pinned SHA-256 before importing previous source in disposable processes. It creates a synthetic pair. Never point this test at deployment data.

```text
python -I -B tests/transition.py PATH/TO/HIVE-retention-22.zip
python -I -B -O tests/transition.py PATH/TO/HIVE-retention-22.zip
python -I -B replay.py --predecessor PATH/TO/HIVE-retention-22.zip --report ../fresh.json
python -I -B -S check_release.py --report ../fresh.json
```

The optional report check compares replay outcomes and recomputes timing summaries, allowing measurements and SQLite versions to vary. A report produced without `--predecessor` omits the transition comparison. The checker validates the shape of the wheel digest. Rebuilding the original artifact requires the pinned build environment.

The synthetic installed-package tests exercise durable admission, issuance, precommit rollback, committed delivery without an ACK, expiry, local confirmation, a retained sequence at index 63 and two independent sender connections. They also reject opposite-operation history, damaged replies, stale acknowledgments and out-of-order retirement. Forced process exit tests cannot establish power-loss behavior, hostile-store resistance or remote exactly-once delivery. Checksums and enrollment binding do not authenticate independent network peers. Keep SQLite files under trusted local access.

The included MIT license preserves the original copyright of Eljo Mustafaj. This candidate packages the supplied HIVE-retention-22 reconciliation, HIVE-outbox-20 sender, durable receiver, HD19 and HLF1 framing and HVFP v2 K/V codec. The source chain is recorded in origin.json. The 0.24.0rc1 and 0.25.0rc1 inventories and evidence remain in `evidence/previous` and `evidence/v25`. The original 0.26.0rc1 manifest and both reports are retained in [evidence/rc1](evidence/rc1). The 0.26.0rc2 revision changes the consumer retirement and worker capacity checks. The paired package modules, loopback adapter, storage formats and final acknowledgment example remain unchanged. The [consumer guide](CONSUMER.md) describes the separate effect store and failure boundaries.
