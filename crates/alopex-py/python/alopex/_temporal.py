"""Convert between Arrow timestamp ticks and Python datetime values without floats."""
from datetime import date, datetime, timedelta, timezone


def _zone(name):
    if name is None:
        return None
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
        micros = tick
        if unit == "ns":
            micros //= 1000
        elif unit == "ms":
            micros *= 1000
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
            value = micros
            if unit == "ms":
                value //= 1000
            elif unit == "ns":
                value *= 1000
        result.append(value)
    return result


_EPOCH_ORDINAL = date(1970, 1, 1).toordinal()


def date_days(values):
    return [None if value is None else value.toordinal() - _EPOCH_ORDINAL for value in values]


def date_values(days):
    return [None if day is None else date.fromordinal(_EPOCH_ORDINAL + day) for day in days]
