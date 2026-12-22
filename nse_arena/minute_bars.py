"""Shared SQL for dating NSE minute bars."""


def trading_date_sql(alias="m"):
    # A legacy row has no trading_date and stores the exchange's wall clock as if it were UTC.
    return (f"COALESCE({alias}.trading_date, "
            f"strftime(to_timestamp({alias}.dateEpoch) AT TIME ZONE 'UTC', '%Y-%m-%d'))")
