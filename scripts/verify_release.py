"""Fail-closed local release walkthrough. Real broker verification is separate."""
import argparse
import hashlib
from importlib.metadata import version
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    # Exclusive creation avoids silently replacing a previous verification receipt.
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open('x') as receipt:
        report = {'source_commit': os.environ.get('GITHUB_SHA') or None, 'schema_version': 1, 'status': 'failed', 'steps': [],
                  'environment': {'python': platform.python_version()},
                  'scope': 'Local synthetic pipeline checks only; real broker gate is separate. '
                           'Elapsed values measure verification, not serving capacity.'}
        env = dict(os.environ, PYTHONPATH=os.pathsep.join([str(ROOT), str(ROOT / 'src')]),
                   PYTHONDONTWRITEBYTECODE='1')
        phase = 'dependencies'
        try:
            for package in ('duckdb', 'pyarrow'):
                report['environment'][package] = version(package)
            with tempfile.TemporaryDirectory(prefix='portfolio-verification-') as tmp:
                steps = [
                    ('pytest', ['-m', 'pytest', '-q']),
                    ('unittest', ['-m', 'unittest', 'discover', '-s', 'tests', '-v']),
                    ('streaming_demo', ['-m', 'rt_data_platform.cli', 'demo']),
                    ('benchmark', ['-m', 'rt_data_platform.cli', 'benchmark', '--events', '5000',
                                   '--output', str(Path(tmp) / 'benchmark.json')]),
                    ('warehouse_atomicity', ['scripts/warehouse_atomicity_audit.py', '--events', '200',
                                             '--output', str(Path(tmp) / 'atomicity.json')]),
                    ('offline_cost', ['scripts/ingestion_cost_audit.py', '--output', str(Path(tmp) / 'cost.json')]),
                    ('tenant_skew', ['-m', 'rt_data_platform.skew_benchmark', '--events', '1000',
                                     '--repeats', '2', '--output', str(Path(tmp) / 'skew.json')]),
                ]
                for name, command in steps:
                    print('Verifying:', name, flush=True)
                    phase = name
                    start = time.perf_counter()
                    result = subprocess.run([sys.executable, '-B'] + command, cwd=ROOT, env=env,
                                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                            timeout=180, check=False)
                    report['steps'].append({'name': name, 'returncode': result.returncode,
                                            'elapsed_seconds': time.perf_counter() - start,
                                            'output_sha256': hashlib.sha256(result.stdout).hexdigest()})
                    if result.returncode:
                        print(result.stdout.decode(errors='replace'), file=sys.stderr)
                        raise RuntimeError('verification failed: ' + name)
                phase = 'cleanup'
            report['status'] = 'passed'
        except Exception as error:
            report['status'] = 'failed'
            report['failure'] = {'phase': phase, 'error_type': type(error).__name__}
            if isinstance(error, subprocess.TimeoutExpired):
                report['failure']['timeout_seconds'] = error.timeout
            raise
        finally:
            json.dump(report, receipt, indent=2)
            receipt.write('\n')
    print('Local verification passed; receipt:', args.output)


if __name__ == '__main__':
    main()
