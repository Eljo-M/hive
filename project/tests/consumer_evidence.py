"""Mutate the consumer traces in memory. No sockets, database or imports from the wheel."""
from copy import deepcopy
from pathlib import Path
import runpy


def main():
    api = runpy.run_path(str(Path(__file__).resolve().parents[1]/'check_release.py'))
    verify = api['check_pipeline']
    changes = [
        (('delivery', 'steps', 4, 2), 3),
        (('delivery', 'crashes', 0, 2), 1),
        (('delivery', 'crashes', 1, 4), 1),
        (('delivery', 'premature'), 'CLOSED'),
        (('delivery', 'consumed', 0), 'APPLIED'),
        (('delivery', 'stops', 1), 'PAUSED'),
        (('boundaries', 'expired'), 'COMMITTED'),
        (('boundaries', 'exhausted'), 'CLOSED'),
        (('sustained', 'final', 'total'), 0),
        (('sustained', 'final', 'order', 3), 3),
        (('sustained', 'capacity_retries'), [3]),
        (('sustained', 'payload_mib_s'), 999),
        (('last_epoch', 'full'), 'EXHAUSTED'),
        (('last_epoch', 'unspent_epoch'), 1),
        (('last_epoch', 'cancelled_while_full'), 'CAPACITY_TIMEOUT'),
        (('last_epoch', 'duplicate', 1), 'CAPACITY'),
        (('last_epoch', 'retry_wait'), 'EXHAUSTED'),
        (('last_epoch', 'retry', 0), 3),
        (('retirement_damage', 0, 'released'), 1),
        (('retirement_damage', 0, 'payload_sha256'), '0'*64),
        (('retirement_damage', 1, 'queued_bytes'), 0),
        (('retirement_damage', 1, 'reopen'), 'OPEN'),
    ]
    for name in ('local', 'repeat'):
        report = api['read']('evidence/' + name + '.json')
        verify(report)
        for index in range(2):
            for path, value in changes:
                changed = deepcopy(report)
                target = changed['pipeline'][index]
                for key in path[:-1]:
                    target = target[key]
                target[path[-1]] = value
                try:
                    verify(changed)
                except SystemExit as error:
                    if str(error).startswith('FAIL '):
                        continue
                    raise
                raise RuntimeError(f'accepted alteration at {path}')
    print('PASS', len(changes), 'alterations rejected per build and interpreter mode')


if __name__ == '__main__':
    main()
