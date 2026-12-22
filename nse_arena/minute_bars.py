"""Shared SQL for dating NSE minute bars."""


def trading_date_sql(alias="m"):
    # A legacy row has no trading_date and stores the exchange's wall clock as if it were UTC.
    # epoch_ms gives a zone-free TIMESTAMP, so the session TimeZone can't move the date.
    return (f"COALESCE({alias}.trading_date::DATE, "
            f"epoch_ms({alias}.dateEpoch::BIGINT * 1000)::DATE)")
