# Lost final acknowledgment

Run this standalone source test with the Python and NumPy versions in [OPERATIONS.md](../OPERATIONS.md). From the release root, run both commands.

```text
python -I -B final_ack/test.py
python -I -B -O final_ack/test.py
```

The test imports the adjacent `src` tree directly. It uses two threads, two disposable SQLite stores, a single listener bound to `127.0.0.1` on an ephemeral port and one fresh TCP connection per attempt. It needs no installation or external service. It creates and removes a temporary folder beside the release. To choose a writable scratch location, run the same commands from an outside directory using the full path to `test.py`.

Each run prints one JSON line. Check for the following sequence.

1. Sequence 0 fills the one-slot queue. Sequence 1 receives `CAPACITY`. The sender waits for confirmation that the consumer released sequence 0.
2. Sequence 1 commits at epoch 2. A test hook interrupts the reply before any ACK bytes are sent. The consumer verifies and releases the final payload. The sender still has its original frame and no reply.
3. The listener remains open. Epoch 3 receives `DUPLICATE` from the retained receipt. The sender records success before signaling that the listener can stop. Both cursors reach 2, both queues are empty and the release order is `[0, 1]`.

The test uses thread events for coordination. These events belong to the caller. HLF1 provides no shutdown handshake or capacity notification. A service should keep accepting retries or reopen the same receiver until it knows the sender recorded the last result. An empty mailbox or an advanced receiver cursor alone cannot establish that.

After `RETRY`, wait for a consumer release or use bounded backoff and check the remaining attempt budget before reserving another epoch. The final sequence uses all three allowed attempts here. Stop on exhaustion. If the receipt expires, follow the explicit paired recovery procedure in [OPERATIONS.md](../OPERATIONS.md). The test covers a dropped reply within the retention interval. It does not simulate a process crash or verify external effects.
