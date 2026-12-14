"""Convert between Arrow timestamp ticks and Python datetime values without floats."""
from datetime import datetime, timedelta, timezone


def _zone(name):
    if name is None:
        return None
    if name == "UTC":
        return timezone.utc
    try:
        from zoneinfo import ZoneInfo
    except ImportError:  # Python 3.8
        from backports.zoneinfo import ZoneInfo  # type: ignore[import-not-found]
    return ZoneInfo(name)


def timestamp_values(ticks, unit, zone):
    tz = _zone(zone)
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc if tz else None)
    result = []
    for tick in ticks:
        if tick is None:
            result.append(None)
            continue
        micros = tick // 1000 if unit == "ns" else tick * 1000 if unit == "ms" else tick
        value = epoch + timedelta(microseconds=micros)
        result.append(value.astimezone(tz) if tz else value)
    return result


def timestamp_ticks(values, unit):
    epoch = datetime(1970, 1, 1)
    result = []
    for value in values:
        if isinstance(value, datetime):
            if value.utcoffset() is not None:
                value = value.astimezone(timezone.utc).replace(tzinfo=None)
            delta = value - epoch
            micros = (delta.days * 86400 + delta.seconds) * 1000000 + delta.microseconds
            value = micros // 1000 if unit == "ms" else micros * 1000 if unit == "ns" else micros
        result.append(value)
    return result
