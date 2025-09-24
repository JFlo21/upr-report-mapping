from datetime import datetime, timedelta
from dateutil.parser import parse as parse_date

def week_start(date_obj):
    """Returns the most recent Sunday before or on the given date (week starts Sunday)."""
    if not isinstance(date_obj, datetime):
        date_obj = parse_date(str(date_obj))

    # Python weekday(): Monday=0, Sunday=6
    # We want to go back to the most recent Sunday
    days_since_sunday = (date_obj.weekday() + 1) % 7
    return date_obj - timedelta(days=days_since_sunday)

def is_one_week_behind(date_str):
    """Checks if a date string is before the start of the week that ended 1 week ago.
    PROMAX should always be 1 week behind the current weekending date."""
    if not date_str:
        return False
    today = datetime.now()
    try:
        date_val = parse_date(str(date_str))
    except Exception:
        return False
    # Start of the week that ended 1 week ago (2 weeks ago from today)
    # If today is 09/28 (Sunday), we want to accumulate up to 09/21 (previous Sunday)
    two_weeks_ago_start = week_start(today) - timedelta(days=7)
    return date_val <= two_weeks_ago_start

# Test the date logic
test_dates = ['2025-09-21', '2025-09-22', '2025-09-28', '2025-10-05']
today = datetime.now()
current_week_start = week_start(today)
two_weeks_ago_start = current_week_start - timedelta(days=7)

print(f'Today: {today.strftime("%Y-%m-%d")}')
print(f'Current week start: {current_week_start.strftime("%Y-%m-%d")}')
print(f'Two weeks ago start: {two_weeks_ago_start.strftime("%Y-%m-%d")}')
print()

for date_str in test_dates:
    is_behind = is_one_week_behind(date_str)
    print(f'{date_str}: {is_behind}')