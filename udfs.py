"""UDFs for the compost windrow pipeline: a turn rule and a rate-limited async forecast lookup."""

import asyncio
from datetime import datetime
from zoneinfo import ZoneInfo

import pixeltable as pxt

HOT_C = 65.0  # above this the pile is cooking its microbes
DRY_PCT = 40.0  # below this the pile stalls


@pxt.udf
def turn_reason(temp_c: float, moisture_pct: float) -> str:
    """Why a windrow needs turning, or 'ok'."""
    if temp_c > HOT_C:
        return 'too hot'
    if moisture_pct < DRY_PCT:
        return 'too dry'
    return 'ok'


@pxt.udf(resource_pool='request-rate:forecast_api')
async def forecast(yard: str, hour: int) -> str:
    """A stand-in for a rate-limited weather API: one task per row, throttled by FORECAST_API_RATE_LIMIT."""
    await asyncio.sleep(0.05)
    return 'rain' if (len(yard) + hour) % 5 == 0 else 'dry'


YARD_TZ = ZoneInfo('America/Los_Angeles')


@pxt.udf
def yard_hour(ts: datetime) -> int:
    """The wall-clock hour in the yard's time zone, whatever offset the probe gateway sent."""
    return ts.astimezone(YARD_TZ).hour
