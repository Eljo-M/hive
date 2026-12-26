# HIVE

**Python · SQLite · TCP**

HIVE moves a fixed sequence of model key/value tensors between local processes. Sender, receiver and consumer persist their progress so a lost acknowledgment can be reconciled even after the payload has been consumed.

## Measured results

The final send attempt now survives a full queue. The consumer checks its durable receipt again before deleting a payload. Both interrupted-retirement cases preserved all **262,144 bytes**. Two independently built wheels passed the installed process tests.

All processes run on a single trusted host. The downstream action is a local transactional tally. Remote side effects and rollback of all stores together are outside this guarantee.

## Verify the included evidence

Use CPython 3.12 from the repository root. This checks the file inventory and recorded results using the standard library. It makes no network requests and needs no GPU.

```sh
python -I -B -S verify.py
```

## Run the project

Open the [project guide](project/README.md) for prerequisites and live tests. Run its commands from `project/`. That directory preserves the exact source, test fixtures and evidence from this build.

The [release](https://github.com/Eljo-M/hive/releases/tag/release-26) contains the tested wheel and SHA-256 checksums. Its Python dependencies and hardware requirements are described in the project guide.

## Source and experiments

- [Mailbox implementation](project/src/hive_mailbox/)
- [Consumer protocol](project/CONSUMER.md)
- [Crash scenarios](project/tests/pipeline.py)
- [Recorded outcomes](project/RESULTS.md)
- [Operations](project/OPERATIONS.md)
