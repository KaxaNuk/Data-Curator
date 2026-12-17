"""
Valid fundamental data row entities, which the tests copy with a single value changed.
"""

import dataclasses
import datetime

from kaxanuk.data_curator.data_blocks.fundamentals import (
    FundamentalDataRow,
    FundamentalDataRowIncomeStatement,
)


# every field of an income statement is nullable, so one without any value is valid:
INCOME_STATEMENT = FundamentalDataRowIncomeStatement(
    **dict.fromkeys(
        field.name
        for field in dataclasses.fields(FundamentalDataRowIncomeStatement)
    )
)
FUNDAMENTAL_DATA_ROW = FundamentalDataRow(
    accepted_date=None,
    balance_sheet=None,
    cash_flow=None,
    income_statement=INCOME_STATEMENT,
    filing_date=datetime.date(2024, 2, 14),
    fiscal_period='Q4',
    fiscal_year=2023,
    period_end_date=datetime.date(2023, 12, 31),
    reported_currency='USD',
)
