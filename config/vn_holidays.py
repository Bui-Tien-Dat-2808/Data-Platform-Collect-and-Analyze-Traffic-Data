"""
Vietnam public holiday calendar (solar + 2025-2030 lunar holidays) with zero external dependencies.
Used by ML congestion forecasting and dbt feature engineering to capture holiday traffic shifts.
"""

from datetime import date, datetime
from typing import FrozenSet, Tuple, Union

# Fixed solar public holidays in Vietnam (month, day):
# - 01/01: Tết Dương lịch
# - 30/04: Ngày Giải phóng miền Nam
# - 01/05: Ngày Quốc tế Lao động
# - 02/09 & 03/09: Lễ Quốc khánh
VN_SOLAR_HOLIDAYS: FrozenSet[Tuple[int, int]] = frozenset(
    {
        (1, 1),
        (4, 30),
        (5, 1),
        (9, 2),
        (9, 3),
    }
)

# Lunar public holidays (Tết Nguyên Đán 5-day core + Giỗ Tổ Hùng Vương 10/3 ÂL), 2025-2030
VN_LUNAR_HOLIDAY_DATES: FrozenSet[str] = frozenset(
    {
        # 2025: Tết (28/01 - 01/02) + Hùng Kings (07/04)
        "2025-01-28", "2025-01-29", "2025-01-30", "2025-01-31", "2025-02-01", "2025-04-07",
        # 2026: Tết (16/02 - 20/02) + Hùng Kings (26/04)
        "2026-02-16", "2026-02-17", "2026-02-18", "2026-02-19", "2026-02-20", "2026-04-26",
        # 2027: Tết (05/02 - 09/02) + Hùng Kings (16/04)
        "2027-02-05", "2027-02-06", "2027-02-07", "2027-02-08", "2027-02-09", "2027-04-16",
        # 2028: Tết (25/01 - 29/01) + Hùng Kings (04/04)
        "2028-01-25", "2028-01-26", "2028-01-27", "2028-01-28", "2028-01-29", "2028-04-04",
        # 2029: Tết (12/02 - 16/02) + Hùng Kings (23/04)
        "2029-02-12", "2029-02-13", "2029-02-14", "2029-02-15", "2029-02-16", "2029-04-23",
        # 2030: Tết (02/02 - 06/02) + Hùng Kings (12/04)
        "2030-02-02", "2030-02-03", "2030-02-04", "2030-02-05", "2030-02-06", "2030-04-12",
    }
)


def is_vn_holiday(value: Union[datetime, date, str]) -> bool:
    """Return True if the given date/datetime/ISO-string falls on a Vietnam public holiday."""
    if isinstance(value, datetime):
        d = value.date()
    elif isinstance(value, date):
        d = value
    elif isinstance(value, str):
        text = value.strip()[:10]
        try:
            d = date.fromisoformat(text)
        except ValueError:
            return False
    else:
        return False

    if (d.month, d.day) in VN_SOLAR_HOLIDAYS:
        return True
    return d.isoformat() in VN_LUNAR_HOLIDAY_DATES
