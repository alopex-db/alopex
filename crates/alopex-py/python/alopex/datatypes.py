"""Logical data types exposed by the Python DataFrame bindings."""
from collections import OrderedDict
from dataclasses import dataclass
from typing import Optional, Type, Union


class _DataTypeClass(type):
    def __repr__(cls):
        return cls.__name__


class DataType(metaclass=_DataTypeClass):
    """Base class for logical column types."""

    __slots__ = ()

    def __repr__(self):
        return type(self).__name__

    def __eq__(self, other):
        return type(self) is other or type(self) is type(other)

    def __hash__(self):
        return hash(type(self))


class Null(DataType):
    pass


class Boolean(DataType):
    pass


class Int32(DataType):
    pass


class Int64(DataType):
    pass


class UInt64(DataType):
    pass


class Float64(DataType):
    pass


class String(DataType):
    pass


@dataclass(frozen=True, repr=False)
class List(DataType):
    """List column with a logical element type."""

    inner: Union[DataType, Type[DataType]]

    def __init__(self, inner):
        if not (isinstance(inner, DataType) or
                isinstance(inner, type) and issubclass(inner, DataType)):
            raise TypeError("List requires a logical element type")
        object.__setattr__(self, "inner", inner)

    def __eq__(self, other):
        if isinstance(other, type):
            return issubclass(other, List)
        return isinstance(other, List) and self.inner == other.inner

    def __hash__(self):
        return hash((type(self), self.inner))

    def __repr__(self):
        return f"List({self.inner!r})"


@dataclass(frozen=True, repr=False)
class Datetime(DataType):
    """Timestamp resolution and optional time zone."""

    time_unit: str = "us"
    time_zone: Optional[str] = None

    def __post_init__(self):
        if self.time_unit not in ("ms", "us", "ns"):
            raise ValueError("Datetime resolution must be ms, us or ns")

    def __eq__(self, other):
        if isinstance(other, type):
            return issubclass(other, Datetime)
        return (isinstance(other, Datetime) and self.time_unit == other.time_unit
                and self.time_zone == other.time_zone)

    def __hash__(self):
        return hash((type(self), self.time_unit, self.time_zone))

    def __repr__(self):
        return f"Datetime(time_unit={self.time_unit!r}, time_zone={self.time_zone!r})"


class Schema(OrderedDict):
    """Column names and logical types in the order of the source frame."""

    def names(self):
        return list(self)

    def dtypes(self):
        return list(self.values())

def _constructor_kind(dtype):
    if isinstance(dtype, _DataTypeClass):
        dtype = dtype()
    if not isinstance(dtype, DataType):
        raise TypeError("schema values must be Alopex data types or supported names")
    if dtype == List(String):
        return "list_utf8"
    if dtype == Datetime():
        return "timestamp_micros"
    return str(dtype).lower()
