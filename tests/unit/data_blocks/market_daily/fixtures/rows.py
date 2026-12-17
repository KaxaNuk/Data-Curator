"""
Valid market data row entities, which the tests copy with a single value changed.
"""

import dataclasses
import datetime

from kaxanuk.data_curator.data_blocks.market_daily import MarketDataDailyRow


# every field of a market data row besides its date is nullable, so one without any value is valid:
MARKET_DATA_DAILY_ROW = MarketDataDailyRow(
    **{
        **dict.fromkeys(
            field.name
            for field in dataclasses.fields(MarketDataDailyRow)
        ),
        'date': datetime.date(2024, 1, 30),
    }
)
