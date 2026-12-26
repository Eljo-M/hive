"""Optional predecessor interoperability test, using one exact local source archive."""
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import zipfile

import numpy as np

PIN = 'c9610c2a602ce605b1cfe2040d49bf23936287544f16dc5312ef0264e1607bcf'
HERE = Path(__file__).resolve()


def require(ok, label):
    if not ok:
        raise RuntimeError(label)


def step(stage, folder):
    if stage == 'candidate':
        import hive_mailbox as h
        require(Path(h.__file__).resolve().is_relative_to(Path(sys.prefix).resolve()), 'install wheel')
        Codec, Config, Limits = h.Codec, h.Config, h.Limits
        deliver = h.deliver
    else:
        sys.path.insert(0,str(folder/'previous'))
        import retained as h
        from codec import Codec
        from durable import Config
        from outbox import Limits, deliver

    key = np.full((4,256,64), 9, dtype='<f2')
    value = np.full_like(key, -12)
    raw = key.tobytes() + value.tobytes()
    identity = sha256(raw).digest()
    cfg = Config(bytes(range(16)), (identity,)*3, ttl_ms=10)
    limits = Limits()
    enrollment = sha256(b'local compatibility fixture only').digest()
    pair = folder/'pair'
    codec = Codec()
    if stage == 'previous':
        h.create(pair,cfg,limits,enrollment)
    time = [100]
    with h.Sender(pair/'tx.sqlite3',cfg,limits,enrollment) as tx, \
         h.Receiver(pair/'rx.sqlite3',cfg,limits,enrollment,timestamp=lambda:time[0]) as rx:
        if stage == 'previous':
            tx.stage(0, codec.encode(key,value,0,True))
            tx.stage(1, None)
            deliver(tx.reserve(0),rx,codec)
            time[0] += 10
            verdict = tx.receive(0,deliver(tx.reserve(0),rx,codec))
            require(verdict=='UNKNOWN_EXPIRED', 'old sender did not stop')
        elif stage == 'candidate':
            row, = rx.inspect(include_payloads=True)['pending']
            require(row['payload']==raw, 'previous bytes changed')
            require(tx.resume_expired(0,pair/'rx.sqlite3')=='LOCAL_DATA', 'expired recovery')
            rx.release(0,identity)
            verdict = tx.receive(1,deliver(tx.reserve(1),rx,codec))
            require(verdict=='CANCELLED', 'previous pending CANCEL')
        else:
            require(tx.inspect()['cursor']==2 and rx.inspect()['released']==1, 'rollback state')
            tx.stage(2,codec.encode(key,value,2,False))
            verdict = tx.receive(2,deliver(tx.reserve(2),rx,codec))
            require(verdict=='COMMITTED', 'rollback could not advance')
            row, = rx.inspect(include_payloads=True)['pending']
            require(row['seq']==2 and row['payload']==raw, 'rollback payload')
        result = [stage, verdict, tx.inspect()['cursor'], rx.inspect()['next_id']]
        print(json.dumps(result))


def main(archive):
    payload = archive.read_bytes()
    require(sha256(payload).hexdigest()==PIN, 'wrong predecessor archive')
    with tempfile.TemporaryDirectory() as root:
        folder = Path(root)
        with zipfile.ZipFile(BytesIO(payload)) as z:
            for file in ['retained.py'] + ['HIVE-outbox-20/'+name+'.py' for name in (
                'outbox', 'codec', 'hlf1', 'rpc', 'durable', 'protocol', 'hive_kv/__init__',
                'hive_kv/fast_path', 'hive_kv/host_bridge', 'hive_kv/guarded_transport',
                'hive_kv/regression_v8_33', 'hive_kv/hysteresis_v8_35', 'hive_kv/causal_policy',
                'hive_kv/link_des', 'hive_kv/paired_holdout', 'hive_kv/reversal_audit',
                'hive_kv/selection_risk')]:
                path = folder/'previous'/file
                path.parent.mkdir(exist_ok=True,parents=True)
                path.write_bytes(z.read(file))
        trace = []
        for stage in ('previous','candidate','rollback'):
            proc = subprocess.run([sys.executable,'-I','-B',*(['-O'] if sys.flags.optimize else []),
                                   str(HERE),'--step',stage,str(folder)], cwd=folder, check=True,
                                  stdout=subprocess.PIPE, timeout=45)
            trace.append(json.loads(proc.stdout))
        print(json.dumps(dict(previous_sha256=PIN, trace=trace), sort_keys=True))


if __name__ == '__main__':
    if len(sys.argv)==4 and sys.argv[1]=='--step':
        step(sys.argv[2],Path(sys.argv[3]))
    elif len(sys.argv)==2:
        main(Path(sys.argv[1]))
    else:
        raise SystemExit('Supply the local HIVE-retention-22.zip predecessor archive')
