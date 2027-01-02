"""Bounded demo monitoring; stop only project producers on unsafe resources."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import time


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--report', type=Path, required=True)
    parser.add_argument('--seconds', type=int, default=3600)
    parser.add_argument('--stop-file', type=Path, required=True)
    args = parser.parse_args()
    end = time.monotonic() + args.seconds
    warned = False
    hot = 0
    while time.monotonic() < end and not args.stop_file.exists():
        command = ['docker', 'stats', '--no-stream', '--format', '{{json .}}']
        r = subprocess.run(command, capture_output=True, text=True, timeout=20)
        rows = [json.loads(line) for line in r.stdout.splitlines() if line.startswith('{')]
        project = [row for row in rows if row['Name'].startswith('pms-')]
        tm = next((row for row in project if 'flink-taskmanager' in row['Name']), None)
        stamp = datetime.now(timezone.utc).isoformat()
        with args.report.open('a') as f:
            f.write('\n```text\n'+stamp+' command: '+' '.join(command)+'\n'+r.stdout+r.stderr+'```\n')
        memory = max((float(row['MemPerc'].strip('%')) for row in project), default=0)
        cpu = sum(float(row['CPUPerc'].strip('%')) for row in project)
        hot = hot + 1 if cpu >= 400 else 0
        if tm and float(tm['MemPerc'].strip('%')) >= 75 and not warned:
            message = stamp+' WARNING: TaskManager memory >=75%'
            print(message, flush=True)
            with args.report.open('a') as f:
                f.write('\n'+message+'\n')
            warned = True
        if r.returncode or not tm or memory >= 80 or hot >= 3 or cpu >= 500:
            names = [row['Name'] for row in project if any(x in row['Name'] for x in
                     ('market-kafka-simulator', 'market-ingestor', 'simulator-1', 'payment-replay-mirror'))]
            message = stamp+f' STOP LOAD: memory={memory} cpu={cpu} metrics_exit={r.returncode}'
            print(message, flush=True)
            with args.report.open('a') as f:
                f.write('\n'+message+'\n')
            if names:
                command = ['docker', 'stop', '--timeout', '5', *names]
                result = subprocess.run(command, capture_output=True, text=True, timeout=60)
                with args.report.open('a') as f:
                    f.write('\n```sh\n'+' '.join(command)+'\n```\n```text\n'+result.stdout+result.stderr+'```\n')
            args.stop_file.with_suffix('.tripped').write_text(message)
            return
        time.sleep(20)


if __name__ == '__main__':
    main()
