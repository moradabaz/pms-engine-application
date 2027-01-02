"""Expose the existing accumulator weight in window results and DynamoDB rows.

The accumulator type and operator graph stay unchanged for savepoint recovery.
Apply only inside the platform image; never edit the reference checkout.
"""
from pathlib import Path

path = Path('/app/streaming/market-pulse-job/src/market_pulse_job/market_pulse.py')
source = path.read_text()
anchors = [
    ('            "sample_count": count,\n',
     '            "sample_count": count,\n            "sample_size_total": weight_total,\n'),
    ('            "sample_count": {"N": str(value["sample_count"])},\n',
     '            "sample_count": {"N": str(value["sample_count"])},\n'
     '            "sample_size_total": {"N": str(value["sample_size_total"])},\n'),
]
for old, new in anchors:
    if new in source:
        continue
    if source.count(old) != 1:
        raise SystemExit('Upstream market window layout changed; inspect before patching')
    source = source.replace(old, new, 1)
compile(source, str(path), 'exec')
path.write_text(source)
