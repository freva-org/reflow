"""Memory and time limits, from reflow's one format to each scheduler's.

reflow takes limits as Slurm writes them, and each executor renders them
for its scheduler:

- memory: a whole number with an optional unit ``K``, ``M``, ``G`` or
  ``T`` (powers of 1024); no unit means megabytes. ``4G``, ``500M``,
  ``500``.
- time: minutes, ``MM:SS``, ``HH:MM:SS``, ``D-HH``, ``D-HH:MM`` or
  ``D-HH:MM:SS``. ``30``, ``02:00:00``, ``1-12:00:00``.

The functions are pure: they only parse and format.
"""

from __future__ import annotations

import math
import re

_MEMORY = re.compile(r"^\s*(\d+)\s*([KMGT]?)B?\s*$", re.IGNORECASE)
_KIB_PER_UNIT = {"K": 1, "M": 1024, "G": 1024**2, "T": 1024**3}


def memory_kib(mem: str) -> int:
    """Return *mem* in kibibytes.

    Raises
    ------
    ValueError
        If *mem* isn't a number with an optional unit K, M, G or T.

    Examples
    --------
    >>> memory_kib("4G"), memory_kib("500"), memory_kib("512K")
    (4194304, 512000, 512)

    """
    match = _MEMORY.match(mem)
    if match is None:
        raise ValueError(f"memory: {mem!r} isn't a number with a unit K, M, G or T")
    number, unit = int(match.group(1)), (match.group(2) or "M").upper()
    return number * _KIB_PER_UNIT[unit]


def memory_mib(mem: str) -> int:
    """Return *mem* in mebibytes, rounded up.

    >>> memory_mib("4G"), memory_mib("1K")
    (4096, 1)
    """
    return math.ceil(memory_kib(mem) / 1024)


def memory_in(mem: str, units: dict[str, int], *, per: int = 1) -> str:
    """Return *mem*, divided by *per*, in the largest of *units* it fills.

    *units* maps each unit's suffix to its size in KiB, e.g.
    ``{"kb": 1, "mb": 1024, "gb": 1024**2}``. The amount is rounded up,
    so a job never gets less than it asked for.

    >>> memory_in("4G", {"kb": 1, "mb": 1024, "gb": 1024**2})
    '4gb'
    >>> memory_in("1500M", {"M": 1024, "G": 1024**2})
    '1500M'
    >>> memory_in("4G", {"M": 1024, "G": 1024**2}, per=3)
    '1366M'
    """
    kib = math.ceil(memory_kib(mem) / per)
    for suffix, size in sorted(units.items(), key=lambda item: -item[1]):
        if kib % size == 0:
            return f"{kib // size}{suffix}"
    suffix, size = min(units.items(), key=lambda item: item[1])
    return f"{math.ceil(kib / size)}{suffix}"


_TIME = re.compile(r"^\s*(?:(\d+)-)?(\d+)(?::(\d+))?(?::(\d+))?\s*$")


def seconds(time_limit: str) -> int:
    """Return *time_limit* in seconds.

    Raises
    ------
    ValueError
        If *time_limit* isn't in one of Slurm's forms.

    Examples
    --------
    >>> seconds("30"), seconds("02:00:00"), seconds("1-12"), seconds("10:30")
    (1800, 7200, 129600, 630)

    """
    match = _TIME.match(time_limit)
    if match is None:
        raise ValueError(f"time: {time_limit!r} isn't minutes, HH:MM:SS or D-HH:MM:SS")
    days, first, second, third = match.groups()
    if days is not None:  # D-HH, D-HH:MM, D-HH:MM:SS
        hours, minutes, secs = int(first), int(second or 0), int(third or 0)
        return ((int(days) * 24 + hours) * 60 + minutes) * 60 + secs
    if third is not None:  # HH:MM:SS
        return (int(first) * 60 + int(second)) * 60 + int(third)
    if second is not None:  # MM:SS
        return int(first) * 60 + int(second)
    return int(first) * 60  # minutes


def hms(time_limit: str) -> str:
    """Return *time_limit* as ``HH:MM:SS``, hours past 24 included.

    >>> hms("1-12:00:00"), hms("90")
    ('36:00:00', '01:30:00')
    """
    total = seconds(time_limit)
    return f"{total // 3600:02d}:{total % 3600 // 60:02d}:{total % 60:02d}"


def hours_minutes(time_limit: str) -> str:
    """Return *time_limit* as ``H:MM``, rounded up to the minute (LSF ``-W``).

    >>> hours_minutes("1-12:00:00"), hours_minutes("00:00:30")
    ('36:00', '0:01')
    """
    minutes = math.ceil(seconds(time_limit) / 60)
    return f"{minutes // 60}:{minutes % 60:02d}"
