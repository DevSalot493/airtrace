"""Helpers for monthly partitions of the readings table."""

from datetime import date

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection


def months_between(start: date, end: date) -> list[date]:
    """First day of every month from start's month through end's month, inclusive."""
    if end < start:
        raise ValueError("end must not be before start")
    months: list[date] = []
    year, month = start.year, start.month
    while (year, month) <= (end.year, end.month):
        months.append(date(year, month, 1))
        month += 1
        if month > 12:
            year, month = year + 1, 1
    return months


async def ensure_readings_partitions(conn: AsyncConnection, start: date, end: date) -> list[str]:
    """Create any missing monthly partitions covering start..end. Safe to call repeatedly."""
    names: list[str] = []
    for month_start in months_between(start, end):
        result = await conn.execute(
            text("SELECT create_readings_partition(:d)"), {"d": month_start}
        )
        names.append(str(result.scalar_one()))
    return names
