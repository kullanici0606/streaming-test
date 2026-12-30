"""Engine-neutral value normalisation and comparison, applied identically to both sides in Python."""
from __future__ import annotations

import datetime as dt
import math
from decimal import Decimal
from typing import Any, Optional, Sequence, Tuple


def normalize(value: Any, kind: str = "", empty_as_null: bool = True, rtrim: bool = False) -> Any:
    if value is None:
        return None
    if isinstance(value, bool):
        return Decimal(int(value))
    if isinstance(value, str):
        if rtrim:
            value = value.rstrip(" ")
        if empty_as_null and value == "":
            return None
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    if isinstance(value, dt.datetime):
        if value.tzinfo is not None:
            value = value.astimezone(dt.timezone.utc).replace(tzinfo=None)
        return value
    if isinstance(value, dt.date):
        return dt.datetime(value.year, value.month, value.day)
    if isinstance(value, float):
        return value if kind == "float" else Decimal(repr(value))
    if isinstance(value, int):
        return Decimal(value)
    if isinstance(value, Decimal):
        return float(value) if kind == "float" else value
    return value


def values_equal(a: Any, b: Any, is_float: bool = False, rel_tol: float = 1e-9, abs_tol: float = 1e-9) -> bool:
    if a is None or b is None:
        return a is None and b is None
    if is_float:
        try:
            fa, fb = float(a), float(b)
        except (TypeError, ValueError):
            return a == b
        if math.isnan(fa) or math.isnan(fb):
            return math.isnan(fa) and math.isnan(fb)
        return math.isclose(fa, fb, rel_tol=rel_tol, abs_tol=abs_tol)
    if isinstance(a, Decimal) and isinstance(b, (int, float)):
        b = Decimal(repr(b)) if isinstance(b, float) else Decimal(b)
    elif isinstance(b, Decimal) and isinstance(a, (int, float)):
        a = Decimal(repr(a)) if isinstance(a, float) else Decimal(a)
    return a == b


def normalize_key_part(value: Any) -> Any:
    """Make key values hashable and identical across drivers (Decimal('5') == 5, date == datetime)."""
    v = normalize(value, empty_as_null=False)
    if isinstance(v, Decimal) and v == v.to_integral_value():
        return int(v)
    if isinstance(v, str):
        return v.rstrip(" ")
    return v


def normalize_key(values: Sequence[Any]) -> Tuple[Any, ...]:
    return tuple(normalize_key_part(v) for v in values)


def jsonable(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else str(value)
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (dt.datetime, dt.date)):
        return value.isoformat()
    if isinstance(value, bytes):
        return "0x" + value[:64].hex() + ("..." if len(value) > 64 else "")
    if isinstance(value, (list, tuple)):
        return [jsonable(v) for v in value]
    if isinstance(value, dict):
        return {str(k): jsonable(v) for k, v in value.items()}
    return str(value)


def as_number(value: Any) -> Optional[Decimal]:
    if value is None:
        return None
    if isinstance(value, Decimal):
        return value
    if isinstance(value, float):
        return Decimal(repr(value))
    return Decimal(value)
