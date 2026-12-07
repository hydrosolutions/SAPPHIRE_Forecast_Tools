"""Shared eligibility rule for scheduled long-term forecasts."""

ISSUE_DAY_TOLERANCE = 5


def within_issue_window(day_offset: int) -> bool:
    """Return whether the signed calendar-day offset is eligible."""
    return abs(day_offset) <= ISSUE_DAY_TOLERANCE
