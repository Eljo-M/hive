# Durable consumer and coordinated stop

The optional consumer adds a synthetic downstream effect to the paired mailbox. It increments a count and adds the unsigned byte values of each K/V payload to a running total. A receipt records the sequence, expected payload digest and amount. The third database is bound to one configured stream, its sender limits and its enrollment. The effect and receipt commit together.

## Reproduce the process test

With Python and NumPy as described in [OPERATIONS.md](OPERATIONS.md), run the adjacent source without installation or use the full offline wheel replay.

```text
python -I -B tests/pipeline.py --source
python -I -B -O tests/pipeline.py --source
python -I -B replay.py --report ../hive-run.json
python -I -B -S check_release.py --report ../hive-run.json
```

Choose a new report path. The tests create fresh temporary stores and bind only to ephemeral ports on `127.0.0.1`. The sender acts as supervisor. A separate receiver process owns the TCP listener and a third process handles the tally and retirement. The supervisor's control pipes carry startup details and observed worker progress. Request and acknowledgment bytes travel over TCP. Workers determine closure from durable state.

## Integrate the workers

Call `hive_mailbox.consumer.provision(folder, cfg, limits, enrollment)` once, in place of pair creation, with a fresh directory. It creates `tx.sqlite3`, `rx.sqlite3` and `effects.sqlite3`. Keep all three on a trusted local filesystem. Quarantine interrupted provisioning. Preserve all three histories with the original stream, configuration, limits and enrollment. Existing pairs cannot acquire retroactive proof of downstream work.

Open an independent `Consumer(folder, cfg, limits, enrollment)` context in each process. The listener and consumer each access the receiver and tally. The supervisor additionally opens the sender. The [complete test](tests/pipeline.py) shows process ownership, timeouts, startup and restart.

1. Start `service.listen(consumer, ready, timeout=60)`. The callback receives the bound loopback port. Provide the same port to the sender. A restarted listener can advertise a new port.
2. Start `service.consume(consumer, timeout=60)` in one active consumer process. It reads the oldest accepted DATA. CANCEL never increments the tally. Keep other callers from invoking `Receiver.release` on this pipeline.
3. Stage a contiguous sequence with the normal sender API. Use one issuer and call `service.send_head(sender, consumer, port, timeout=10)` for each pending head. It checks capacity after a refusal and also before spending the final DATA attempt, including a stream configured with just one attempt. If the receiver has already advanced past the requested sequence, an explicit retry can obtain the original disposition even while the mailbox is full. A CANCEL needs no payload slot.
4. After the entire configured stream, call `service.shutdown(sender, consumer, timeout=10)`. The supervisor checks a complete, immutable sender prefix and compares it with receiver operation history. It verifies one ordered receipt per accepted DATA and an empty queue before committing the close marker. The listener and consumer each observe this marker and return `CLOSED`. Join both workers and inspect their exit codes.

## Handle interruptions

| Observation | Action |
|---|---|
| `UNKNOWN` | Keep the original request. Inspect the sender. A committed receiver may be ahead. Use `retry_unknown=True` only for an intentional fresh epoch on that same head. |
| `CAPACITY_TIMEOUT` | Let the consumer release space. Call again with the same stores. Waiting on a full queue preserves the attempt budget. |
| `DEADLINE`, `PAUSED` or `DRAIN_TIMEOUT` | The requested operation did not finish within its budget. Inspect state, restart paused workers and resume. A pause does not create a close marker. |
| `EXHAUSTED_UNKNOWN`, `EXHAUSTED` or `BLOCKED` | Stop issuing. Preserve the evidence and investigate. No new epoch is available after exhaustion. |
| `UNKNOWN_EXPIRED` | Preserve the expired packet. Use the explicit [paired recovery procedure](OPERATIONS.md#operate-and-recover) only if the histories agree. |
| `AWAITING_SENDER` | Keep or restart the listener. A drained receiver cannot establish that the sender recorded its final result. |
| `CLOSED` | The durable barrier is satisfied. Reopening the same stream preserves that decision. |
| Effect audit failure | Stop all workers, preserve the three databases and any journals, and investigate the exact receipt and payload. Do not manually retire the row or create a replacement tally. |

Budgets use a monotonic clock and limit polling, acceptance and socket waits. They cannot interrupt an in-progress SQLite call, filesystem access, scheduling delay or application hook. A call can return after its budget expires. The sender's durable attempt limit provides a separate upper bound on reservations.

## Failure boundaries

The second transaction rechecks the receiver history, tally, seal, pending receipt and exact queue head under the same SQLite write locks used to delete the payload. The post-deletion audit runs before commit. A failed check rolls back retirement. If a receipt disappears or the tally changes in the gap after the first commit, the remaining payload is still available for investigation. This check covers both first delivery and replay after a crash.

The capacity wait protects a local final reservation from a known full mailbox. It cannot guarantee a reply after a reservation has committed. A connection failure or process exit can still consume the final attempt. Preserve an unresolved outcome in that case.

The consumer validates both database histories under a transaction. A crash before the tally transaction commits rolls back its receipt and increment. A crash after that commit leaves one receipt ahead of the receiver's released count. On restart the worker verifies the exact pending item against the receipt, skips the increment and releases the item. A crash after retirement leaves no outstanding effect. Receipts remain for the full finite stream, up to 64 rows. The effect store is capped at 32 pages of 4 KiB. Account separately for journals, application buffers and process memory.

This design relies on trusted local storage, ordered immutable streams, one consumer, one issuer and an effect that fits in the same SQLite transaction as its receipt. It does not cover independent services, power loss, hostile peers or restoring an old snapshot. An external API needs a durable idempotency mechanism of its own. Never replace, rewind or independently restore one of the databases.
