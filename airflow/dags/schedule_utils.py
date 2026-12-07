"""Pure-Python Day/Night adaptive scheduling helpers for the traffic pipeline DAG."""

from datetime import timezone
from zoneinfo import ZoneInfo

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")


def _to_vn_time(logical_date):
    """Convert a naive (assumed UTC) or aware datetime to Asia/Ho_Chi_Minh."""
    if logical_date.tzinfo is None:
        logical_date = logical_date.replace(tzinfo=timezone.utc)
    return logical_date.astimezone(VN_TZ)


def _is_night_window(vn_dt) -> bool:
    """Return True during off-peak overnight hours (00:00 - 04:59 Vietnam time)."""
    return 0 <= vn_dt.hour < 5


def should_collect_incidents(logical_date=None, dag_run=None, **_kwargs) -> bool:
    """
    Collect Tier 1 incidents every 5 minutes during 05:00-23:59 VN,
    and every 30 minutes overnight (00:00-04:59 VN). Manual runs always run.
    Daily Tier 1 total: (228 day + 10 night) * 3 cities = 714 req/day.
    """
    if getattr(dag_run, "run_type", None) == "manual" or logical_date is None:
        return True
    vn_dt = _to_vn_time(logical_date)
    if _is_night_window(vn_dt):
        return vn_dt.minute % 30 == 0
    return True


def should_collect_traffic_flow(logical_date=None, dag_run=None, **_kwargs) -> bool:
    """
    Collect Hanoi corridor traffic flow every 15 minutes during 05:00-23:59 VN,
    and every 30 minutes overnight (00:00-04:59 VN). Manual runs always run.
    Daily total: (76 day + 10 night) * 12 points = 1,032 req/day.
    """
    if getattr(dag_run, "run_type", None) == "manual" or logical_date is None:
        return True
    vn_dt = _to_vn_time(logical_date)
    if _is_night_window(vn_dt):
        return vn_dt.minute % 30 == 0
    return vn_dt.minute % 15 == 0


def should_run_daily_retention(logical_date=None, dag_run=None, **_kwargs) -> bool:
    """
    Run rolling snapshot retention once daily at 03:00 AM Vietnam time.
    Skipped on manual triggers so ad-hoc runs stay fast and non-destructive.
    """
    if getattr(dag_run, "run_type", None) == "manual" or logical_date is None:
        return False
    vn_dt = _to_vn_time(logical_date)
    return vn_dt.hour == 3 and vn_dt.minute == 0
