"""Memory and time limits, from Slurm's forms to each scheduler's."""

from __future__ import annotations

import pytest

from reflow.executors.units import (
    hms,
    hours_minutes,
    memory_in,
    memory_kib,
    memory_mib,
    seconds,
)


@pytest.mark.parametrize(
    ("mem", "kib"),
    [
        ("4G", 4 * 1024**2),
        ("500M", 500 * 1024),
        ("500", 500 * 1024),  # no unit: megabytes
        ("1T", 1024**3),
        ("64K", 64),
        ("2g", 2 * 1024**2),
        ("8GB", 8 * 1024**2),
    ],
)
def test_memory(mem: str, kib: int) -> None:
    assert memory_kib(mem) == kib


@pytest.mark.parametrize("bad", ["", "4X", "-1G", "1.5G", "G"])
def test_bad_memory(bad: str) -> None:
    with pytest.raises(ValueError, match="memory"):
        memory_kib(bad)


def test_memory_is_rounded_up() -> None:
    assert memory_mib("1K") == 1
    assert memory_in("4G", {"kb": 1, "mb": 1024, "gb": 1024**2}) == "4gb"
    assert memory_in("1500M", {"K": 1, "M": 1024, "G": 1024**2}) == "1500M"
    assert memory_in("1G", {"M": 1024, "G": 1024**2}, per=3) == "342M"
    assert memory_in("1K", {"M": 1024, "G": 1024**2}) == "1M"  # never less


@pytest.mark.parametrize(
    ("time", "secs"),
    [
        ("30", 1800),
        ("10:30", 630),
        ("02:00:00", 7200),
        ("1-12", 129600),
        ("1-12:30", 131400),
        ("2-00:00:01", 172801),
        ("0", 0),
    ],
)
def test_seconds(time: str, secs: int) -> None:
    assert seconds(time) == secs


@pytest.mark.parametrize("bad", ["", "1h", "1:2:3:4", "-5", "a-1"])
def test_bad_time(bad: str) -> None:
    with pytest.raises(ValueError, match="time"):
        seconds(bad)


def test_time_forms() -> None:
    assert hms("1-12:00:00") == "36:00:00"
    assert hours_minutes("00:00:30") == "0:01"
    assert hours_minutes("90") == "1:30"
