"""Challenge the report verifier independently of source-tree hashes, entirely in memory."""
from copy import deepcopy
from pathlib import Path
import runpy


def main():
    root = Path(__file__).resolve().parents[1]
    verifier = runpy.run_path(str(root/'check_release.py'))
    report = verifier['read']('evidence/local.json')
    verify = verifier['check_loopback']
    verify(report)
    changes = [
        (('refused', 0), 'untested'),
        (('steady', 'p95_ns'), 1),
        (('steady', 'payload_mib_s'), 999.0),
        (('steady', 'stage_to_commit_ns', 2), -1),
        (('steady', 'elapsed_ns'), 1),
        (('pressure', 'restart', 'sender_cursor'), 1),
        (('pressure', 'attempts', 1, 1), 1),
        (('pressure', 'decisions', 2), 'COMMITTED'),
        (('pressure', 'request_bytes'), 0),
        (('pressure', 'receiver', 'order', 0), 1),
        (('pressure', 'receiver', 'statuses', 0), 'ACK'),
        (('pressure', 'receiver', 'payload_sha256'), '0'*64),
        (('pressure', 'receiver', 'peak_bytes'), 3*262144),
        (('pressure', 'receiver', 'released'), 15),
    ]
    for index in range(2):
        for path, value in changes:
            sample = deepcopy(report)
            target = sample['loopback'][index]
            for key in path[:-1]:
                target = target[key]
            target[path[-1]] = value
            try:
                verify(sample)
            except SystemExit as error:
                if str(error).startswith('FAIL '):
                    continue
                raise
            raise RuntimeError(f'accepted changed evidence at {path}')
    print('PASS', len(changes), 'altered reports rejected per recorded mode')


if __name__ == '__main__':
    main()
