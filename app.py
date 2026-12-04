"""Compost windrow turn scheduler built with Pixeltable.

`Readings` stores each probe reading (temperature, moisture) with a time zone aware timestamp; computed columns give
the local yard hour, a turn decision and a rate-limited async forecast. `Turns` logs each turn. `run.py` plays several
scheduled ticks against these tables with idempotent inserts and late corrections.
"""

from datetime import timedelta

import pixeltable as pxt
import pixeltable.functions as pxtf
from udfs import forecast, turn_reason, yard_hour

TableModel = pxt.model_base()


class Readings(TableModel, name='readings'):
    reading_id = pxt.Column(type=pxt.String, primary_key=True)
    windrow: pxt.String
    yard: pxt.String
    read_at: pxt.Timestamp
    temp_c: pxt.Float
    moisture_pct: pxt.Float
    local_hour = yard_hour(read_at)
    reason = turn_reason(temp_c, moisture_pct)
    sky = forecast(yard, local_hour)
    next_check = read_at + timedelta(hours=12)


class Turns(TableModel, name='turns'):
    turn_id = pxt.Column(type=pxt.String, primary_key=True)
    windrow: pxt.String
    turned_at: pxt.Timestamp
    crew: pxt.String | None
    logged_at = pxtf.timestamp.now()
