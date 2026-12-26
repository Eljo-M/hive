"""Build a disposable offline wheel, install it, then run installed-API checks."""
import argparse
from hashlib import sha256
from importlib.metadata import version
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tempfile
import tomllib


ROOT = Path(__file__).resolve().parent
PROJECT = tomllib.loads((ROOT / 'pyproject.toml').read_text(encoding='utf8'))['project']


def run(args, cwd, env, *, report=False):
    proc = subprocess.run(args, cwd=cwd, env=env, check=True, timeout=360,
                          stdout=subprocess.PIPE if report else None)
    if report:
        return json.loads(proc.stdout)


def exercise(stage, predecessor=None):
    source = stage / 'source'
    source.mkdir()
    for name in ('README.md', 'pyproject.toml', 'LICENSE'):
        if (ROOT / name).is_file():
            shutil.copyfile(ROOT / name, source / name)
    shutil.copytree(ROOT / 'src', source / 'src', ignore=shutil.ignore_patterns('__pycache__'))
    wheels = stage / 'wheels'
    env = dict(os.environ, PIP_DISABLE_PIP_VERSION_CHECK='1', PIP_NO_INDEX='1',
               SOURCE_DATE_EPOCH='1704067200', PIP_NO_CACHE_DIR='1', PYTHONDONTWRITEBYTECODE='1')
    python = [sys.executable, '-I', '-B']
    pip = python + ['-m', 'pip', '--isolated', '--disable-pip-version-check']
    run(pip + ['wheel', '--no-cache-dir', '--no-deps', '--no-build-isolation', '--no-index',
               '--wheel-dir', str(wheels), str(source)], stage, env)
    wheel, = wheels.glob('*.whl')
    prefix = stage / 'env'
    run(python + ['-m', 'venv', '--without-pip', str(prefix)], stage, env)
    exe = prefix / ('Scripts/python.exe' if os.name == 'nt' else 'bin/python')
    # Reuse preinstalled packages read-only. Never install into the original environment.
    sites = [p for p in sys.path if Path(p).name in ('site-packages', 'dist-packages')]
    target = next(prefix.glob('Lib/site-packages' if os.name == 'nt' else 'lib/python*/site-packages'))
    (target / 'deps.pth').write_text(''.join(p+'\n' for p in sites), encoding='utf8')
    run(pip + ['--python', str(exe), 'install', '--no-compile', '--no-index', '--no-deps',
               '--no-cache-dir', '--ignore-installed', str(wheel)], stage, env)
    deps = PROJECT['dependencies']
    for line in deps:
        name, want = line.split('==')
        if version(name) != want:
            raise RuntimeError('expected preinstalled '+line)
    results = dict(name=PROJECT['name'], version=PROJECT['version'], python=platform.python_version(),
                   system=platform.system(), arch=platform.machine(), dependencies=deps,
                   wheel=wheel.name, wheel_sha256=sha256(wheel.read_bytes()).hexdigest(),
                   build={k:version(k) for k in ('pip','wheel','setuptools')}, runs=[], loopback=[],
                   pipeline=[], source_final_ack=[])
    for opt in ([], ['-O']):
        def test(file, *args):
            return run([str(exe), '-I', '-B', *opt, str(ROOT / 'tests' / file), *args],
                       stage, env, report=True)

        mode = 'optimized' if opt else 'normal'
        data = test('installed.py')
        if data['installed'] is not True:
            raise RuntimeError('expected installed wheel')
        print('installed.py', mode, data['counts'], flush=True)
        tcp = test('loopback.py')
        pipeline = test('pipeline.py')
        if pipeline['installed'] is not True:
            raise RuntimeError('expected installed pipeline')
        for result in (data, tcp, pipeline):
            if result['version'] != PROJECT['version'] or result['mode'] != mode:
                raise RuntimeError('wrong interpreter mode or installation')
        results['runs'].append(data)
        results['loopback'].append(tcp)
        results['pipeline'].append(pipeline)
        results['source_final_ack'].append(test('../final_ack/test.py'))
        print('pipeline.py', mode, pipeline['delivery']['stops'], pipeline['delivery']['final'],
              flush=True)
        for case in ('steady', 'pressure'):
            t = tcp[case]
            print('loopback.py', mode, case, t['payload_mib_s'], 'MiB/s',
                  'p95', round(t['p95_ns']/1e6, 3), 'ms', flush=True)
        if predecessor:
            transition = test('transition.py', str(predecessor.resolve()))
            results.setdefault('transitions', []).append(dict(transition, mode=mode))
            print('transition.py', mode, transition['trace'], flush=True)
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--report', type=Path, help='new JSON file outside this release')
    parser.add_argument('--scratch', type=Path, help='parent of the temporary build directory')
    parser.add_argument('--predecessor', type=Path, help='also replay the pinned predecessor archive')
    args = parser.parse_args()
    if not sys.flags.isolated or not sys.flags.dont_write_bytecode:
        parser.error('invoke as python -I -B replay.py')
    for path in (args.scratch, args.report):
        if path and path.resolve().is_relative_to(ROOT):
            parser.error('choose a path outside this source tree')
    with tempfile.TemporaryDirectory(prefix='wheel-', dir=args.scratch) as scratch:
        results = exercise(Path(scratch).resolve(), args.predecessor)
    if args.report:
        with args.report.open('x', encoding='utf8', newline='\n') as f:
            print(json.dumps(results, indent=2, sort_keys=True, allow_nan=False), file=f)


if __name__ == '__main__':
    main()
