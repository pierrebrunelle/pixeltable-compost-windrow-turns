"""Part of the compost windrow turns API example built with Pixeltable.
"""

import sys
import time
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pixeltable as pxt

TARGET = sys.argv[1] if len(sys.argv) > 1 else 'windrows'
readings = pxt.get_table(f'{TARGET}/readings')
turns = pxt.get_table(f'{TARGET}/turns')

LA = ZoneInfo('America/Los_Angeles')
START = datetime(2026, 3, 7, 6, 0, tzinfo=LA)  # the night before daylight saving time starts
WINDROWS = [('W1', 'north'), ('W2', 'north'), ('W3', 'south'), ('W4', 'south')]


def probe(tick: int) -> list[dict]:
    """What the yard's probes report at one tick: 12 hours apart, one tick logged in UTC like a gateway would."""
    when = START + timedelta(hours=12 * tick)
    if tick == 2:
        when = when.astimezone(timezone.utc)
    return [
        {
            'reading_id': f'{w}-{tick}',
            'windrow': w,
            'yard': yard,
            'read_at': when,
            'temp_c': 52.0 + 6.0 * tick + 4.0 * i,
            'moisture_pct': 55.0 - 7.0 * tick - 3.0 * i,
        }
        for i, (w, yard) in enumerate(WINDROWS)
    ]


for tick in range(3):
    t0 = time.perf_counter()
    status = readings.insert(probe(tick), if_exists='ignore')
    print(f'tick {tick}: inserted {status.num_rows} rows in {time.perf_counter() - t0:.2f}s')

again = readings.insert(probe(0), if_exists='ignore')
print(f'tick 0 again: inserted {again.num_rows} rows (idempotent)')

# A late correction from the probe gateway: matched by primary key, only changed rows recompute.
readings.batch_update([{'reading_id': 'W3-1', 'windrow': 'W3', 'yard': 'south', 'read_at': START, 'temp_c': 71.5,
                        'moisture_pct': 48.0}])

latest = (
    readings.order_by(readings.read_at, asc=False)
    .select(readings.reading_id, readings.read_at, readings.local_hour, readings.reason, readings.sky, readings.next_check)
    .collect()
)
for row in latest:
    print(f"{row['reading_id']:5} {row['read_at']}  hour={row['local_hour']:2}  {row['reason']:8} {row['sky']:5} next {row['next_check']}")

due = readings.where(readings.reason != 'ok').select(readings.windrow).distinct().collect()
now = datetime.now(LA)
turns.insert(
    [{'turn_id': f"{r['windrow']}-{now:%Y%m%d}", 'windrow': r['windrow'], 'turned_at': now, 'crew': 'day crew'} for r in due],
    if_exists='ignore',
)
print(f'logged {turns.count()} turns for windrows: {sorted(r["windrow"] for r in due)}')
print('versions of readings:', len(readings.get_versions()))
