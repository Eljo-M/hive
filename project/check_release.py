"""Read-only integrity and evidence checks. No project imports or package installation."""
import argparse
from hashlib import sha256, shake_256
import json
from pathlib import Path
import re
import tomllib


ROOT = Path(__file__).resolve().parent
HEX = re.compile(r'[0-9a-f]{64}')
NAME = 'hive-mailbox'
ORIGIN = 'c9610c2a602ce605b1cfe2040d49bf23936287544f16dc5312ef0264e1607bcf'
PREVIOUS = '0476ad01b6c9de8c4e6d00f3640a2544e6202802996996a54eb28441ffb019e6'
V25 = '3e43f2a04b00a6bef42e82cadad7f0eb21c65b16671313991b3e0e34f6b4555e'
RC1 = '5c2b38502ccd61ef16e9e746ab4ec5a5c1b7ec05a1b116ae17dd35985ab3d3a2'


def check(condition, message):
    if not condition:
        raise SystemExit('FAIL ' + message)


def unique(pairs):
    record = dict(pairs)
    check(len(record) == len(pairs), 'duplicate JSON field')
    return record


def read(relative):
    return json.loads((ROOT / relative).read_text(encoding='utf8'), object_pairs_hook=unique)


def verify_source():
    inventory = {}
    for p in ROOT.rglob('*'):
        name = p.relative_to(ROOT).as_posix()
        check(not p.is_symlink() and not getattr(p, 'is_junction', lambda: False)(), name)
        if p.is_dir() or name == 'hashes.json':
            continue
        check(p.is_file() and (p.suffix in {'.py','.md','.json','.toml'} or name == 'LICENSE'),
              'unexpected file ' + name)
        data = p.read_bytes()
        check(b'\0' not in data, 'binary data in ' + name)
        text = data.decode('utf8')
        if p.suffix == '.py':
            compile(text, name, 'exec', dont_inherit=True)
        inventory[name] = sha256(data).hexdigest()
    check(inventory == read('hashes.json'), 'source manifest or file inventory changed')
    origin = read('origin.json')
    check(origin['sha256'] == ORIGIN and all(HEX.fullmatch(h) for h in origin['source_files'].values()),
          'upstream provenance')
    project = tomllib.loads((ROOT/'pyproject.toml').read_text(encoding='utf8'))['project']
    check(project['name'] == NAME and project['version'] == '0.26.0rc2', 'distribution metadata')
    check(inventory['evidence/rc1/manifest.json'] == RC1, 'consumer predecessor manifest')
    for name, digest in read('evidence/rc1/manifest.json').items():
        if name in ('evidence/local.json', 'evidence/repeat.json'):
            check(inventory[name.replace('evidence/', 'evidence/rc1/')] == digest,
                  'retained consumer report ' + name)
        if name.startswith('src/') and not name.endswith(('/consumer.py','/service.py')):
            check(inventory[name] == digest, 'retained consumer module ' + name)
    check(inventory['evidence/v25/manifest.json'] == V25, '0.25 manifest')
    for name, digest in read('evidence/v25/manifest.json').items():
        if name.startswith(('src/', 'tests/', 'final_ack/')):
            check(inventory[name] == digest, 'retained module ' + name)
        if name in ('evidence/local.json', 'evidence/repeat.json'):
            check(inventory[name.replace('evidence/', 'evidence/v25/')] == digest, 'retained ' + name)
    manifest = 'evidence/previous/manifest.json'
    check(inventory[manifest] == PREVIOUS, 'previous manifest')
    previous = read(manifest)
    for file in ('origin.json', 'LICENSE', 'evidence/local.json', 'evidence/transition.json'):
        retained = file.replace('evidence/', 'evidence/previous/')
        check(inventory[retained] == previous[file], 'retained record ' + file)
    for file, digest in previous.items():
        if file.startswith('src/') or file.startswith('tests/'):
            check(inventory[file] == digest, 'existing module changed ' + file)
    return project


def evidence(report, project):
    check(report['name']==NAME and report['version']==project['version'] and
          report['dependencies']==project['dependencies'] and
          report['wheel']==NAME.replace('-','_')+'-'+project['version']+'-py3-none-any.whl'
          and HEX.fullmatch(report['wheel_sha256']), 'build record')
    normal, optimized = report['runs']
    check(normal['installed'] is True and normal['version']==project['version'] and
          normal['mode']=='normal' and optimized == (normal | {'mode':'optimized'}),
          'installed runtime modes')
    check_loopback(report)
    check_pipeline(report)
    check(report['source_final_ack'] == read('final_ack/results.json'), 'final ACK replay')
    return normal


def check_trial(trial, pressure):
    """Recompute the sequence, capacity response, payload identity and reported rates."""
    count = 16 if pressure else 32
    n = 2 * 4 * 256 * 64 * 2
    digest = sha256()
    attempts, statuses, decisions = [], [], []
    for seq in range(count):
        digest.update(shake_256(b'HIVE TCP fixture v1' + bytes([seq])).digest(n))
        attempts.append([seq, 1])
        if pressure and seq != 1:
            attempts.append([seq, 2])
            if seq > 1:
                statuses.append('CAPACITY')
                decisions.append('RETRY')
        statuses.append('DUPLICATE' if pressure and seq == 0 else 'ACK')
        decisions.append('COMMITTED')
    restart = dict(exit=73, pending_epoch=1, receiver_applied=1, sender_cursor=0)
    check(trial['restart'] == (restart if pressure else None)
          and trial['delay_ms'] == (10 if pressure else 0), 'restart or delay')
    check(trial['attempts'] == attempts and trial['decisions'] == decisions
          and trial['sender_cursor'] == count and trial['sender_remaining'] == 0,
          'sender order, epoch or completion')
    check(trial['receiver'] == dict(applied=count, released=count, remaining=0,
          statuses=statuses, order=list(range(count)), peak_bytes=n*(2 if pressure else 1),
          payload_sha256=digest.hexdigest()), 'delivery, queue bound or byte identity')
    # HLF1 (20 B), HD19 prefix (65 B), raw HVFP overhead (48 B) or ACK trailer (17 B).
    check(trial['request_bytes'] == len(attempts)*(20+65+48+n)
          and trial['reply_bytes'] == len(statuses)*(20+65+17)
          and trial['payload_bytes'] == count*n, 'framed byte accounting')
    samples, elapsed = trial['stage_to_commit_ns'], trial['elapsed_ns']
    check(len(samples) == count and all(type(t) is int and t > 0 for t in samples)
          and type(elapsed) is int and sum(samples) <= elapsed, 'trial duration')
    check(trial['p50_ns'] == sorted(samples)[(50*count+99)//100-1]
          and trial['p95_ns'] == sorted(samples)[(95*count+99)//100-1]
          and trial['payload_mib_s'] == round(count*n*1e9/(2**20*elapsed), 4),
          'latency or throughput summary')


def check_loopback(report):
    controls = ['issue past pending head', 'oversize header', 'truncated request',
                'bad request CRC', 'trailing request', 'missing half-close', 'stale reply',
                'truncated reply', 'trailing reply', 'bad reply CRC']
    for mode, run in zip(('normal', 'optimized'), report['loopback'], strict=True):
        check(run['mode'] == mode and run['version'] == report['version'] and
              run['refused'] == controls, 'loopback mode or controls')
        check_trial(run['steady'], False)
        check_trial(run['pressure'], True)


def check_pipeline(report):
    n = 262144
    amounts = [sum(shake_256(b'HIVE consumer fixture v1'+bytes([i])).digest(n)) for i in range(12)]

    def terminal(ids, cancelled=0):
        values = [amounts[i] for i in ids]
        return dict(order=ids, amounts=values, applied=len(ids), count=len(ids), released=len(ids),
                    cancelled=cancelled, next_id=len(ids)+cancelled, queued_bytes=0,
                    closed=True, total=sum(values))

    steps = [['COMMITTED', 1, 1, 'ACK'], ['CAPACITY_TIMEOUT', 1, 1, 'CAPACITY'],
             ['CAPACITY_TIMEOUT', 1, 1, 'CAPACITY'], ['UNKNOWN', 1, 2, None],
             ['UNKNOWN', 1, 2, None], ['COMMITTED', 2, 3, 'DUPLICATE']]
    crashes = [['before_effect_commit', 71, 0, 0, 0, n],
               ['after_effect_commit', 72, 1, amounts[0], 0, n]]
    ids = [i for i in range(12) if i not in (3, 8)]
    for mode, run in zip(('normal', 'optimized'), report['pipeline'], strict=True):
        check(run['mode'] == mode and run['version'] == report['version'] and run['installed'] is True,
              'pipeline wheel and mode')
        check(run['delivery'] == dict(steps=steps, attempts=3, slow_ms=75, crashes=crashes,
              consumed=['REPLAYED','APPLIED'], premature='AWAITING_SENDER', stops=['CLOSED','CLOSED'],
              final=terminal([0,1])), 'effect, unknown or coordinated shutdown')
        check(run['boundaries'] == dict(paused=['PAUSED','PAUSED'], drain='DRAIN_TIMEOUT',
              after_release=['after_release',74,1,amounts[0],1,0], mixed=terminal([0],1),
              exhausted='EXHAUSTED_UNKNOWN', expired='UNKNOWN_EXPIRED', explicit='LOCAL_DATA'),
              'pause, release, exhaustion or expiry')
        check(run['refused'] == ['wrong sender path', 'missing effect store', 'missing receipt',
              'wrong identity', 'changed tally', 'changed effect and tally', 'altered stop',
              'wrong binding'], 'effect refusal controls')
        last = dict(first='COMMITTED', full='CAPACITY_TIMEOUT', unspent_epoch=0,
                    resumed='COMMITTED', cancelled_while_full='CANCELLED', final=terminal([0,1],1),
                    retry_wait='CAPACITY_TIMEOUT', duplicate=[2,'DUPLICATE'], retry=[2,'ACK'],
                    retry_final=terminal([0,1]))
        check(json.dumps(run.get('last_epoch'), sort_keys=True) == json.dumps(last, sort_keys=True),
              'last epoch capacity, cancellation or retry')
        head = sha256(shake_256(b'HIVE consumer fixture v1'+bytes([0])).digest(n)).hexdigest()
        retained = [dict(replay=replay, released=0, queued_bytes=n, reopen='REFUSED',
                         payload_sha256=head) for replay in (False, True)]
        check(json.dumps(run.get('retirement_damage'), sort_keys=True)
              == json.dumps(retained, sort_keys=True), 'unsafe retirement after damage')
        stream = run['sustained']
        retries = stream['capacity_retries']
        check(retries == sorted(set(retries)) and set(retries) <= set(ids[1:]),
              'retries outside eligible DATA')
        expected = [[i, 1 + int(i in retries), 'ACK' if i in ids else 'CANCELLED'] for i in range(12)]
        check(stream['reservations'] == expected and stream['final'] == terminal(ids, 2)
              and stream['floor'] == 8, 'sustained epochs, effects or retention')
        elapsed = stream['elapsed_ns']
        check(type(elapsed) is int and elapsed > 0 and stream['payload_bytes'] == n*len(ids)
              and stream['delay_ms'] == 75 and
              stream['payload_mib_s'] == round(n*len(ids)*1e9/(2**20*elapsed), 4),
              'sustained byte or timing accounting')


def check_results(reports):
    rows = []
    sustained = []
    for build, report in enumerate(reports, 1):
        for run in report['pipeline']:
            t = run['sustained']
            sustained.append(f"| Run {build} | {run['mode'].title()} | {len(t['capacity_retries'])} "
                             f"| {t['elapsed_ns']/1e9:.3f} | {t['payload_mib_s']:.4f} |")
        for run in report['loopback']:
            for name in ('steady', 'pressure'):
                t = run[name]
                rows.append(
                    f"| {build} | {run['mode'].title()} | {name.title()} | {t['sender_cursor']} "
                    f"| {t['elapsed_ns']/1e9:.3f} | {t['payload_mib_s']:.4f} "
                    f"| {t['p50_ns']/1e6:.3f} | {t['p95_ns']/1e6:.3f} |")
    document = (ROOT/'RESULTS.md').read_text(encoding='utf8').splitlines()
    check([line for line in document if re.match(r'^\| [0-9]', line)] == rows,
          'published measurement table')
    check([line for line in document if line.startswith('| Run ')] == sustained,
          'published consumer measurements')


def main():
    import struct
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--report', type=Path, help='also verify a fresh replay JSON file')
    args = parser.parse_args()
    project = verify_source()
    final = read("final_ack/results.json")
    expected = dict(attempts=[[0,1],[1,1],[1,2],[1,3]],outcomes=["ACK","CAPACITY","DROPPED","DUPLICATE"],
                    receiver_cursor=2,released=[0,1],sender_cursor=2)
    check(final == [dict(expected,mode=m) for m in ("normal","optimized")],"lost final acknowledgment")
    report = read('evidence/local.json')
    data = evidence(report, project)
    repeat = read('evidence/repeat.json')
    check(evidence(repeat, project) == data and repeat['wheel_sha256'] == report['wheel_sha256']
          and repeat['build'] == report['build'], 'repeat build or test outcomes')
    check_results([report, repeat])
    transition = read('evidence/transition.json')
    check(transition == dict(previous_sha256=ORIGIN, modes=['normal','optimized'],
                             trace=[['previous','UNKNOWN_EXPIRED',0,1],
                                    ['candidate','CANCELLED',2,2],
                                    ['rollback','COMMITTED',3,3]]), 'predecessor round trip')
    check(report['transitions'] == [dict(mode=mode, previous_sha256=ORIGIN,
          trace=transition['trace']) for mode in transition['modes']], 'wheel transition records')
    check(project['license']=='MIT' and sha256((ROOT/'LICENSE').read_bytes()).hexdigest()
          ==read('origin.json')['source_files']['HIVE-outbox-20/LICENSE'], 'license')
    # Regenerate independent raw FP16 bytes with struct. No NumPy or codec import.
    key = b''.join(struct.pack('<e', i % 113) for i in range(65536))
    value = b''.join(struct.pack('<e', -(i % 113)-3.5) for i in range(65536))
    check(sha256(key+value).hexdigest()==data['frame_sha256'], 'K/V fixture identity')
    check(data['counts']==dict(contenders=2, exact_payloads=5, max_completed=64,
                               process_exits=11, refusals=19), 'coverage counts')
    check(data['contenders']==['ALREADY_RECONCILED','LOCAL_DATA'] and
          data['data']==dict(attempts=2, confirmed=[63], cursor=64, reply='EXPIRED', result='LOCAL_DATA')
          and data['cancel']==dict(attempts=2, confirmed=[0], cursor=1, reply='EXPIRED',
                                  result='LOCAL_CANCEL'), 'retention decisions')
    check(data['admission']==[['stage_after_commit',0,0],['reserve_after_commit',1,0],
                              ['after_bit',2,0],['record_after_reply',3,1]], 'crash boundaries')
    refused = data['refused']
    check(len(refused)==19 and {'stale ACK','full queue','K/V swap','retired prefix',
                               'opposite operation','wrong sibling path','damaged durable reply',
                               'missing supplied packet','pruned confirmation'} <= set(refused),
          'negative controls')
    if args.report:
        fresh = read(args.report.resolve())
        observed = evidence(fresh, project)
        check(observed == (data | {'sqlite': observed['sqlite']}), 'installed test outcomes')
        if 'transitions' in fresh:
            check(fresh['transitions'] == report['transitions'], 'fresh transition records')
        print('PASS fresh replay outcomes and timing arithmetic')
    print('PASS', NAME, 'source and recorded installed tests in both modes')
    print('SQLite', data['sqlite'], data['counts'])
    print('Two matching wheels. Per build and mode: 48 payloads, 1 lost reply, 14 capacity retries, 10 refusals')
    print('Durable consumer: 3 crash boundaries, final ACK retry, ordered drain, 8 refusals')
    print('Last epoch retained, duplicate and CANCEL allowed, two damaged retirements refused')


if __name__ == '__main__':
    main()
