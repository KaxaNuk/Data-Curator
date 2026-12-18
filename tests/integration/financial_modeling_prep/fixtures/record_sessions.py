"""
Record, from the live Financial Modeling Prep web service, the anonymized sessions the provider's mock answers from.

Run it inside the development environment, with the name of the session to record as its argument, and the API key
of an account with the session's plan in the ``KNDC_API_KEY_FMP`` environment variable:

    python -m tests.integration.financial_modeling_prep.fixtures.record_sessions paid_plan

The sessions are the free plan's and the paid plan's, and one for each edge case, named like it, recorded with a paid
plan's API key. An edge case no real company's data was found with is derived from a real company's data: its recipe
names the derivation of `RecordDerivations` that adds the problem to the records of the responses of a path, with the
smallest change that adds it, once they're anonymized like any other, so the anonymization reads them as the web
service wrote them.

Each session follows its `SessionRecipe`: after validating the API key, it asks a new provider for each of its data
requests, so each one is recorded as the provider makes it on its first use, like a test with a new provider does.
The provider's requests go through `RecordingHttpClient`, which records every exchange in the format
`financial_modeling_prep_mock` reads, and the session is saved only after anonymizing them:

* The real symbols, and the company's CIK and name, are replaced.
* The statements, dividends and splits, which the paid plans answer with the company's whole history, can be trimmed
  to the years around the recorded market data, or around an edge case's problem, as can the market data.
* The prices and dividends are scaled by a random walk factor shared by every value of the same date, so each day
  keeps its open, high, low and close relative to each other, as do the unadjusted and adjusted prices. The
  split-adjusted dividends are then derived from their anonymized dividend, by their original ratio.
* The volumes are scaled by a random walk factor of their own.
* The amounts of money in the statements are scaled by a slower random walk factor shared by every value of the same
  period, so each period keeps its accounting relations up to rounding, and the share counts by a constant factor,
  with the earnings per share following both.
* The ratios, like the dividend yields or the split ratios, and the dates are kept, as the provider checks their
  relations to each other.
* The error responses are kept as they are, as they hold no data.

The random walk factors revert to their scale, so they don't drift away from it over the years, and depend only on the
date, so a company's values are anonymized the same way in every session. Each walk goes forward and backward from the
same start date, with a separate generator each way, so anonymizing earlier dates doesn't change the later factors.
Each scaled number keeps the precision the web service gives its field, and the bodies are written the way the web
service writes them.
"""

import argparse
import collections
import dataclasses
import datetime
import email.message
import functools
import io
import itertools
import json
import logging
import math
import os
import pathlib
import pickle
import random
import typing
import urllib.error
import urllib.parse
import urllib.request
import urllib.response

from kaxanuk.data_curator.data_blocks.base_data_block import BaseDataBlock
from kaxanuk.data_curator.data_blocks.dividends import DividendsDataBlock
from kaxanuk.data_curator.data_blocks.fundamentals import FundamentalsDataBlock
from kaxanuk.data_curator.data_blocks.market_daily import MarketDailyDataBlock
from kaxanuk.data_curator.data_blocks.splits import SplitsDataBlock
from kaxanuk.data_curator.data_providers import financial_modeling_prep
from kaxanuk.data_curator.entities import Configuration
from kaxanuk.data_curator.exceptions import (
    DataCuratorError,
    DataProviderPaymentError,
    IdentifierNotFoundError,
)
from kaxanuk.data_curator.services.http_client import HttpClient
from .financial_modeling_prep_mock import (
    ALL_NULL_FIELD,
    DISCREPANT_FILINGS,
    DUPLICATE_EX_DIVIDEND_DATES,
    DUPLICATE_FILINGS,
    DUPLICATE_MARKET_DATES,
    DUPLICATE_SPLIT_DATES,
    EARLY_BALANCE_SHEETS,
    EARLY_FILING_DATES,
    EMPTY_DIVIDEND_DATES,
    EMPTY_EX_DIVIDEND_DATE,
    EMPTY_FILING_DATE,
    EMPTY_INCOME_STATEMENTS,
    EMPTY_MARKET_DATE,
    EMPTY_SPLIT_DATE,
    FREE_PLAN_API_KEY,
    FREE_PLAN_UNCOVERED_SYMBOL,
    FREQUENCY_CHANGE,
    HALF_YEARLY_REPORTS,
    HAPPY_PATH_END_DATE,
    HAPPY_PATH_START_DATE,
    HAPPY_PATH_SYMBOL,
    INCONSISTENT_ADJUSTED_DIVIDENDS,
    IRREGULAR_FILINGS,
    LATE_DECLARED_DIVIDENDS,
    LATE_INCOME_STATEMENT,
    MISMATCHED_FILING_DATES,
    MISMATCHED_PERIOD_ENDS,
    MISSING_CASH_FLOW_STATEMENTS,
    MISSING_FISCAL_PERIOD,
    MISSING_INCOME_STATEMENT,
    MIXED_TYPE_DIVIDENDS,
    NEW_COMPANY_NULL_FILING_DATES,
    NULL_FILING_DATE,
    NULL_MARKET_DATE,
    NULL_OPTIONAL_STATEMENT_FILING_DATES,
    PAID_PLAN_API_KEY,
    PLACEHOLDER_FILING_DATES,
    UNKNOWN_SYMBOL,
    UNKNOWN_SYMBOL_EDGE_CASE,
    EdgeCase,
    RecordedResponse,
    RequestKey,
    build_request_key,
)


API_KEY_ENVIRONMENT_VARIABLE = 'KNDC_API_KEY_FMP'
ANONYMIZED_CIK = '0000000000'
ANONYMIZED_COMPANY_NAME = 'KaxaNuk Test Company Inc.'
# the only response headers recorded, as the rest are about the connection, not the answer
RECORDED_HEADER_NAMES = (
    'Content-Type',
    'Retry-After',
)

# a company with a split and several dividends inside the happy path dates
HAPPY_PATH_SOURCE_SYMBOL = 'AAPL'
# a company listed outside the US, which the free plan doesn't cover
FREE_PLAN_UNCOVERED_SOURCE_SYMBOL = '7203.T'
# the symbol the provider searches for to validate an API key, which every session records, anonymized like the happy
# path company it belongs to, so every session answers its validation the same
API_KEY_VALIDATION_SYMBOL_ANONYMIZATIONS = {
    financial_modeling_prep.FinancialModelingPrep.CONNECTION_VALIDATION_TICKER: HAPPY_PATH_SYMBOL,
}

# the dates the random walk factors are generated for, which every scaled value's date has to be inside of, and the
# date the random walks start from, going forward and backward from it
ANONYMIZED_DATES_START_DATE = datetime.date(1985, 1, 1)
ANONYMIZED_DATES_END_DATE = datetime.date(2026, 12, 31)
RANDOM_WALK_START_DATE = datetime.date(2019, 1, 1)
RANDOM_SEED = 6534

BALANCE_SHEET_STATEMENT_PATH = '/stable/balance-sheet-statement'
CASH_FLOW_STATEMENT_PATH = '/stable/cash-flow-statement'
DIVIDENDS_PATH = '/stable/dividends'
INCOME_STATEMENT_PATH = '/stable/income-statement'
MARKET_DATA_DAILY_SPLIT_ADJUSTED_PATH = '/stable/historical-price-eod/full'
MARKET_DATA_DAILY_UNADJUSTED_PATH = '/stable/historical-price-eod/non-split-adjusted'
MARKET_DATA_PATHS = frozenset({
    '/stable/historical-price-eod/dividend-adjusted',
    MARKET_DATA_DAILY_SPLIT_ADJUSTED_PATH,
    MARKET_DATA_DAILY_UNADJUSTED_PATH,
})
SPLITS_PATH = '/stable/splits'
STATEMENT_PATHS = frozenset({
    BALANCE_SHEET_STATEMENT_PATH,
    CASH_FLOW_STATEMENT_PATH,
    INCOME_STATEMENT_PATH,
})
TRIMMED_PATHS = STATEMENT_PATHS | MARKET_DATA_PATHS | {
    DIVIDENDS_PATH,
    SPLITS_PATH,
}

# the number fields of each kind; any other number of a statement is an amount of money
PER_SHARE_FIELD_NAMES = frozenset({
    'eps',
    'epsDiluted',
})
PRICE_FIELD_NAMES = frozenset({
    'adjClose',
    'adjDividend',
    'adjHigh',
    'adjLow',
    'adjOpen',
    'change',
    'close',
    'dividend',
    'high',
    'low',
    'open',
    'vwap',
})
RATIO_FIELD_NAMES = frozenset({
    'changePercent',
    'denominator',
    'numerator',
    'yield',
})
SHARE_COUNT_FIELD_NAMES = frozenset({
    'weightedAverageShsOut',
    'weightedAverageShsOutDil',
})
VOLUME_FIELD_NAMES = frozenset({
    'volume',
})

# the scale, daily volatility and daily reversion to the scale of each random walk factor, and the share counts'
# constant factor; the reversion keeps the factors around their scale over the years, instead of drifting away
MONEY_FACTOR_SCALE = 0.0137
MONEY_FACTOR_DAILY_VOLATILITY = 0.004
MONEY_FACTOR_DAILY_REVERSION = 0.002
PRICE_FACTOR_SCALE = 1.7
PRICE_FACTOR_DAILY_VOLATILITY = 0.012
PRICE_FACTOR_DAILY_REVERSION = 0.002
SHARE_COUNT_FACTOR = 0.0091
VOLUME_FACTOR_SCALE = 0.6
VOLUME_FACTOR_DAILY_VOLATILITY = 0.08
VOLUME_FACTOR_DAILY_REVERSION = 0.1

# the decimals a scaled price keeps when the response has none of its field with decimals to go by
DEFAULT_PRICE_DECIMALS = 2
# the fields derived from another field of their record, rederived from its anonymized value by their original ratio,
# so rounding doesn't break their exact relation, like a dividend without later splits equalling its adjusted one
DERIVED_FIELD_BASE_NAMES = {
    'adjDividend': 'dividend',
}

type ResponseRecord = dict[str, typing.Any]
type RecordDerivation = typing.Callable[
    [list[ResponseRecord]],
    list[ResponseRecord],
]


@dataclasses.dataclass(
    frozen=True,
    kw_only=True,
    slots=True,
)
class Anonymization:
    """
    How to anonymize the responses of a session.

    Attributes
    ----------
    kept_records_end_date
        The last date of the statements, dividends, splits and market data kept
    kept_records_start_date
        The first date of the statements, dividends, splits and market data kept
    money_factors
        The factor the amounts of money are scaled by, for each date
    price_factors
        The factor the prices are scaled by, for each date
    symbol_anonymizations
        The symbol replacing each symbol requested
    volume_factors
        The factor the volumes are scaled by, for each date
    """

    kept_records_end_date: datetime.date
    kept_records_start_date: datetime.date
    money_factors: dict[datetime.date, float]
    price_factors: dict[datetime.date, float]
    symbol_anonymizations: dict[str, str]
    volume_factors: dict[datetime.date, float]


@dataclasses.dataclass(
    frozen=True,
    kw_only=True,
    slots=True,
)
class DataRequest:
    """
    A request to the provider for a data block of a symbol, made like Data Curator makes it.

    Attributes
    ----------
    data_block
        The data block requested
    expected_error_class
        The exact class of the error the request is expected to fail with, or None when it's expected to succeed
    period
        The period of the configuration the request is made with
    symbol
        The real symbol requested
    """

    data_block: type[BaseDataBlock]
    expected_error_class: type[DataCuratorError] | None = None
    period: str = 'quarterly'
    symbol: str


class RecordDerivations:
    """
    The derivations adding a problem no real company's data was found with to the records of a real response.

    Each one makes the smallest change that adds its problem, so the rest of the records stay as the web service gave
    them. The ones changing a field take its name, given by the recipe through `functools.partial`.
    """

    @staticmethod
    def blank_latest_record_field(
        records: list[ResponseRecord],
        *,
        field_name: str,
    ) -> list[ResponseRecord]:
        """
        Blank a field of the latest record, which is the first one, the way the web service writes its empty fields.

        Parameters
        ----------
        records
            The records of a response
        field_name
            The name of the field blanked

        Returns
        -------
        The records, with the field of the latest one an empty string
        """
        return [
            {
                **records[0],
                field_name: '',
            },
            *records[1:],
        ]

    @staticmethod
    def drop_latest_record(
        records: list[ResponseRecord],
    ) -> list[ResponseRecord]:
        """
        Drop the latest record, which is the first one, as the web service sorts the records from the latest.

        Parameters
        ----------
        records
            The records of a response

        Returns
        -------
        The records, without the latest one
        """
        return records[1:]

    @staticmethod
    def null_every_record_field(
        records: list[ResponseRecord],
        *,
        field_name: str,
    ) -> list[ResponseRecord]:
        """
        Null a field of every record, the way the web service writes its missing values.

        Parameters
        ----------
        records
            The records of a response
        field_name
            The name of the field nulled

        Returns
        -------
        The records, with the field null in all of them
        """
        return [
            {
                **record,
                field_name: None,
            }
            for record in records
        ]

    @staticmethod
    def null_latest_record_field(
        records: list[ResponseRecord],
        *,
        field_name: str,
    ) -> list[ResponseRecord]:
        """
        Null a field of the latest record, which is the first one, the way the web service writes its missing values.

        Parameters
        ----------
        records
            The records of a response
        field_name
            The name of the field nulled

        Returns
        -------
        The records, with the field of the latest one null
        """
        return [
            {
                **records[0],
                field_name: None,
            },
            *records[1:],
        ]

    @staticmethod
    def quote_latest_record_field(
        records: list[ResponseRecord],
        *,
        field_name: str,
    ) -> list[ResponseRecord]:
        """
        Write a field of the latest record, which is the first one, as text, so its values change type between records.

        Parameters
        ----------
        records
            The records of a response
        field_name
            The name of the field written as text

        Returns
        -------
        The records, with the field of the latest one written as text
        """
        return [
            {
                **records[0],
                field_name: str(records[0][field_name]),
            },
            *records[1:],
        ]

    @staticmethod
    def repeat_latest_record(
        records: list[ResponseRecord],
    ) -> list[ResponseRecord]:
        """
        Repeat the latest record, which is the first one, as the web service sorts the records from the latest.

        Parameters
        ----------
        records
            The records of a response

        Returns
        -------
        The records, with the latest one repeated right after itself
        """
        return [
            records[0],
            *records,
        ]


@dataclasses.dataclass(
    frozen=True,
    kw_only=True,
    slots=True,
)
class SessionRecipe:
    """
    How to record a session: what to request, and how to anonymize the answers.

    Attributes
    ----------
    data_requests
        The data requested, each from a new provider, after validating the API key
    kept_records_end_date
        The last date of the statements, dividends, splits and market data kept
    kept_records_start_date
        The first date of the statements, dividends, splits and market data kept
    record_derivations
        The derivation of the anonymized records of the successful responses of each path, for a derived edge case
    session_file_name
        The name of the file the session is saved to, inside this folder
    symbol_anonymizations
        The symbol replacing each symbol requested, which is the same for one that isn't real
    test_api_key
        The test API key the mock answers from the session for
    """

    data_requests: tuple[DataRequest, ...]
    kept_records_end_date: datetime.date = datetime.date.max
    kept_records_start_date: datetime.date = datetime.date.min
    record_derivations: dict[str, RecordDerivation] = dataclasses.field(default_factory=dict)
    session_file_name: str
    symbol_anonymizations: dict[str, str]
    test_api_key: str

    @classmethod
    def for_edge_case(
        cls,
        edge_case: EdgeCase,
        *,
        data_requests: tuple[DataRequest, ...],
        kept_records_end_date: datetime.date = datetime.date.max,
        kept_records_start_date: datetime.date = datetime.date.min,
        record_derivations: dict[str, RecordDerivation] | None = None,
    ) -> 'SessionRecipe':
        """
        Build the recipe of an edge case's session, recorded with a paid plan's API key under the edge case's symbol.

        Parameters
        ----------
        edge_case
            The edge case
        data_requests
            The data requested of the company showing the edge case's problem, or the one it's derived from
        kept_records_end_date
            The last date of the statements, dividends, splits and market data kept
        kept_records_start_date
            The first date of the statements, dividends, splits and market data kept
        record_derivations
            The derivation of the anonymized records of the successful responses of each path, for a derived edge case

        Returns
        -------
        The edge case's recipe
        """
        return cls(
            data_requests=data_requests,
            kept_records_end_date=kept_records_end_date,
            kept_records_start_date=kept_records_start_date,
            record_derivations=record_derivations or {},
            session_file_name=edge_case.session_file_name,
            symbol_anonymizations={
                data_request.symbol: edge_case.symbol
                for data_request in data_requests
            },
            test_api_key=PAID_PLAN_API_KEY,
        )


# every data type of the happy path company, which every session records
HAPPY_PATH_DATA_REQUESTS = (
    DataRequest(
        data_block=MarketDailyDataBlock,
        symbol=HAPPY_PATH_SOURCE_SYMBOL,
    ),
    DataRequest(
        data_block=FundamentalsDataBlock,
        period='annual',
        symbol=HAPPY_PATH_SOURCE_SYMBOL,
    ),
    DataRequest(
        data_block=FundamentalsDataBlock,
        period='quarterly',
        symbol=HAPPY_PATH_SOURCE_SYMBOL,
    ),
    DataRequest(
        data_block=DividendsDataBlock,
        symbol=HAPPY_PATH_SOURCE_SYMBOL,
    ),
    DataRequest(
        data_block=SplitsDataBlock,
        symbol=HAPPY_PATH_SOURCE_SYMBOL,
    ),
)
# every data type of the symbols a free plan answers with a payment error, whether they're listed or not
FREE_PLAN_REFUSED_DATA_REQUESTS = tuple(
    DataRequest(
        data_block=data_block,
        expected_error_class=DataProviderPaymentError,
        symbol=symbol,
    )
    for symbol in (
        FREE_PLAN_UNCOVERED_SOURCE_SYMBOL,
        UNKNOWN_SYMBOL,
    )
    for data_block in (
        MarketDailyDataBlock,
        FundamentalsDataBlock,
        DividendsDataBlock,
        SplitsDataBlock,
    )
)

SESSION_RECIPES = {
    'free_plan': SessionRecipe(
        data_requests=(
            *HAPPY_PATH_DATA_REQUESTS,
            *FREE_PLAN_REFUSED_DATA_REQUESTS,
        ),
        session_file_name='free_plan_session.pkl',
        symbol_anonymizations={
            FREE_PLAN_UNCOVERED_SOURCE_SYMBOL: FREE_PLAN_UNCOVERED_SYMBOL,
            HAPPY_PATH_SOURCE_SYMBOL: HAPPY_PATH_SYMBOL,
            UNKNOWN_SYMBOL: UNKNOWN_SYMBOL,
        },
        test_api_key=FREE_PLAN_API_KEY,
    ),
    'paid_plan': SessionRecipe(
        data_requests=HAPPY_PATH_DATA_REQUESTS,
        kept_records_end_date=datetime.date(2021, 12, 31),
        kept_records_start_date=datetime.date(2019, 1, 1),
        session_file_name='paid_plan_session.pkl',
        symbol_anonymizations={
            HAPPY_PATH_SOURCE_SYMBOL: HAPPY_PATH_SYMBOL,
        },
        test_api_key=PAID_PLAN_API_KEY,
    ),
    # NLS's statements leave some fields empty in every period, like its treasury stock
    ALL_NULL_FIELD.name: SessionRecipe.for_edge_case(
        ALL_NULL_FIELD,
        data_requests=(
            DataRequest(
                data_block=FundamentalsDataBlock,
                symbol='NLS',
            ),
        ),
        kept_records_end_date=datetime.date(2021, 12, 31),
        kept_records_start_date=datetime.date(2019, 1, 1),
    ),
    # LWAC's statements of its quarter ended on 2025-03-31 were accepted at different times of the same day
    DISCREPANT_FILINGS.name: SessionRecipe.for_edge_case(
        DISCREPANT_FILINGS,
        data_requests=(
            DataRequest(
                data_block=FundamentalsDataBlock,
                symbol='LWAC',
            ),
        ),
    ),
    # MSFT's special dividend of 2004 shared its ex-dividend date with a regular one
    DUPLICATE_EX_DIVIDEND_DATES.name: SessionRecipe.for_edge_case(
        DUPLICATE_EX_DIVIDEND_DATES,
        data_requests=(
            DataRequest(
                data_block=DividendsDataBlock,
                symbol='MSFT',
            ),
        ),
        kept_records_end_date=datetime.date(2005, 12, 31),
        kept_records_start_date=datetime.date(2004, 1, 1),
    ),
    # AINV's quarterly statements repeat their filing of its quarter ended on 2024-12-31
    DUPLICATE_FILINGS.name: SessionRecipe.for_edge_case(
        DUPLICATE_FILINGS,
        data_requests=(
            DataRequest(
                data_block=FundamentalsDataBlock,
                symbol='AINV',
            ),
        ),
        kept_records_end_date=datetime.date(2025, 12, 31),
        kept_records_start_date=datetime.date(2024, 1, 1),
    ),
    # derived, as no company's prices were found to repeat a date: MSFT's prices of June 2021, with its latest
    # split-adjusted prices repeated
    DUPLICATE_MARKET_DATES.name: SessionRecipe.for_edge_case(
        DUPLICATE_MARKET_DATES,
        data_requests=(
            DataRequest(
                data_block=MarketDailyDataBlock,
                symbol='MSFT',
            ),
        ),
        kept_records_end_date=datetime.date(2021, 6, 30),
        kept_records_start_date=datetime.date(2021, 6, 1),
        record_derivations={
            MARKET_DATA_DAILY_SPLIT_ADJUSTED_PATH: RecordDerivations.repeat_latest_record,
        },
    ),
    # derived, as no company's splits were found to repeat a date: NVDA's splits, with its latest split repeated
    DUPLICATE_SPLIT_DATES.name: SessionRecipe.for_edge_case(
        DUPLICATE_SPLIT_DATES,
        data_requests=(
            DataRequest(
                data_block=SplitsDataBlock,
                symbol='NVDA',
            ),
        ),
        record_derivations={
            SPLITS_PATH: RecordDerivations.repeat_latest_record,
        },
    ),
    # AIV's balance sheets have filing dates from before the end of their periods, unlike its other statements
    EARLY_BALANCE_SHEETS.name: SessionRecipe.for_edge_case(
        EARLY_BALANCE_SHEETS,
        data_requests=(
            DataRequest(
                data_block=FundamentalsDataBlock,
                symbol='AIV',
            ),
        ),
        kept_records_end_date=datetime.date(2022, 12, 31),
        kept_records_start_date=datetime.date(2022, 1, 1),
    ),
    # ACV's statements filed at the end of 2010 are of periods ending on 2011-01-31
    EARLY_FILING_DATES.name: SessionRecipe.for_edge_case(
        EARLY_FILING_DATES,
        data_requests=(
            DataRequest(
                data_block=FundamentalsDataBlock,
                period='annual',
                symbol='ACV',
            ),
            DataRequest(
                data_block=FundamentalsDataBlock,
                symbol='ACV',
            ),
        ),
        kept_records_end_date=datetime.date(2012, 6, 30),
        kept_records_start_date=datetime.date(2009, 7, 1),
    ),
    # FRG's dividend with its ex-dividend date on 2023-06-30 has empty declaration, record and payment dates
    EMPTY_DIVIDEND_DATES.name: SessionRecipe.for_edge_case(
        EMPTY_DIVIDEND_DATES,
        data_requests=(
            DataRequest(
                data_block=DividendsDataBlock,
                symbol='FRG',
            ),
        ),
        kept_records_end_date=datetime.date(2023, 12, 31),
        kept_records_start_date=datetime.date(2023, 1, 1),
    ),
    # derived, as no company's dividends were found without an ex-dividend date: MSFT's dividends of 2023, with the
    # latest one's ex-dividend date empty
    EMPTY_EX_DIVIDEND_DATE.name: SessionRecipe.for_edge_case(
        EMPTY_EX_DIVIDEND_DATE,
        data_requests=(
            DataRequest(
                data_block=DividendsDataBlock,
                symbol='MSFT',
            ),
        ),
        kept_records_end_date=datetime.date(2023, 12, 31),
        kept_records_start_date=datetime.date(2023, 1, 1),
        record_derivations={
            DIVIDENDS_PATH: functools.partial(
                RecordDerivations.blank_latest_record_field,
                field_name='date',
            ),
        },
    ),
    # derived, as the statements found without a filing date have a null one instead of an empty one: MSFT's quarterly
    # statements of 2023, with the latest income statement's filing date empty
    EMPTY_FILING_DATE.name: SessionRecipe.for_edge_case(
        EMPTY_FILING_DATE,
        data_requests=(
            DataRequest(
                data_block=FundamentalsDataBlock,
                symbol='MSFT',
            ),
        ),
        kept_records_end_date=datetime.date(2023, 12, 31),
        kept_records_start_date=datetime.date(2023, 1, 1),
        record_derivations={
            INCOME_STATEMENT_PATH: functools.partial(
                RecordDerivations.blank_latest_record_field,
                field_name='filingDate',
            ),
        },
    ),
    # CEN has quarterly balance sheets, but no quarterly income statements
    EMPTY_INCOME_STATEMENTS.name: SessionRecipe.for_edge_case(
        EMPTY_INCOME_STATEMENTS,
        data_requests=(
            DataRequest(
                data_block=FundamentalsDataBlock,
                symbol='CEN',
            ),
        ),
    ),
    # derived, as no company's prices were found without a date: MSFT's prices of June 2021, with the date of its
    # latest unadjusted prices empty
    EMPTY_MARKET_DATE.name: SessionRecipe.for_edge_case(
        EMPTY_MARKET_DATE,
        data_requests=(
            DataRequest(
                data_block=MarketDailyDataBlock,
                symbol='MSFT',
            ),
        ),
        kept_records_end_date=datetime.date(2021, 6, 30),
        kept_records_start_date=datetime.date(2021, 6, 1),
        record_derivations={
            MARKET_DATA_DAILY_UNADJUSTED_PATH: functools.partial(
                RecordDerivations.blank_latest_record_field,
                field_name='date',
            ),
        },
    ),
    # derived, as no company's splits were found without a date: TSLA's splits, with the latest one's date empty
    EMPTY_SPLIT_DATE.name: SessionRecipe.for_edge_case(
        EMPTY_SPLIT_DATE,
        data_requests=(
            DataRequest(
                data_block=SplitsDataBlock,
                symbol='TSLA',
            ),
        ),
        record_derivations={
            SPLITS_PATH: functools.partial(
                RecordDerivations.blank_latest_record_field,
                field_name='date',
            ),
        },
    ),
    # DINEA.MX reported quarterly until its quarter ended on 2025-06-30, and half-yearly afterwards
    FREQUENCY_CHANGE.name: SessionRecipe.for_edge_case(
        FREQUENCY_CHANGE,
        data_requests=(
            DataRequest(
                data_block=FundamentalsDataBlock,
                symbol='DINEA.MX',
            ),
        ),
        kept_records_end_date=datetime.date(2026, 12, 31),
        kept_records_start_date=datetime.date(2024, 7, 1),
    ),
    # ORR.AX reports half-yearly, so each of its quarterly statements spans half a year
    HALF_YEARLY_REPORTS.name: SessionRecipe.for_edge_case(
        HALF_YEARLY_REPORTS,
        data_requests=(
            DataRequest(
                data_block=FundamentalsDataBlock,
                symbol='ORR.AX',
            ),
        ),
        kept_records_end_date=datetime.date(2023, 12, 31),
        kept_records_start_date=datetime.date(2019, 1, 1),
    ),
    # AINV's split-adjusted dividends change their ratio to their dividends with no split between them
    INCONSISTENT_ADJUSTED_DIVIDENDS.name: SessionRecipe.for_edge_case(
        INCONSISTENT_ADJUSTED_DIVIDENDS,
        data_requests=(
            DataRequest(
                data_block=DividendsDataBlock,
                symbol='AINV',
            ),
        ),
        kept_records_end_date=datetime.date(2021, 12, 31),
        kept_records_start_date=datetime.date(2020, 1, 1),
    ),
    # SMCI filed its statements of the periods from mid 2017 to early 2019 late, after those of later periods
    IRREGULAR_FILINGS.name: SessionRecipe.for_edge_case(
        IRREGULAR_FILINGS,
        data_requests=(
            DataRequest(
                data_block=FundamentalsDataBlock,
                period='annual',
                symbol='SMCI',
            ),
            DataRequest(
                data_block=FundamentalsDataBlock,
                symbol='SMCI',
            ),
        ),
        kept_records_end_date=datetime.date(2019, 12, 31),
        kept_records_start_date=datetime.date(2016, 7, 1),
    ),
    # FMG.AX's dividend with its ex-dividend date on 2021-03-01 was declared after that date
    LATE_DECLARED_DIVIDENDS.name: SessionRecipe.for_edge_case(
        LATE_DECLARED_DIVIDENDS,
        data_requests=(
            DataRequest(
                data_block=DividendsDataBlock,
                symbol='FMG.AX',
            ),
        ),
        kept_records_end_date=datetime.date(2021, 12, 31),
        kept_records_start_date=datetime.date(2020, 7, 1),
    ),
    # MSFT's income statement of 1997-12-31 has a filing date from after the one of its filing of 1998-03-31, whose
    # statements have different accepted dates
    LATE_INCOME_STATEMENT.name: SessionRecipe.for_edge_case(
        LATE_INCOME_STATEMENT,
        data_requests=(
            DataRequest(
                data_block=FundamentalsDataBlock,
                symbol='MSFT',
            ),
        ),
        kept_records_end_date=datetime.date(1998, 9, 30),
        kept_records_start_date=datetime.date(1997, 9, 1),
    ),
    # AIG's balance sheets of 2022-06-30 and 2023-03-31 have filing dates from some days before the ones of the income
    # statements of the same periods, and the ones of 2022-09-30 and 2023-06-30 from a day after
    MISMATCHED_FILING_DATES.name: SessionRecipe.for_edge_case(
        MISMATCHED_FILING_DATES,
        data_requests=(
            DataRequest(
                data_block=FundamentalsDataBlock,
                symbol='AIG',
            ),
        ),
        kept_records_end_date=datetime.date(2023, 6, 30),
        kept_records_start_date=datetime.date(2022, 4, 1),
    ),
    # the statements of each of TER's filings of its quarters of 2011 have the same fiscal period, but end it on
    # different dates: the balance sheets and cash flow statements of its first three quarters end them a few days after
    # the income statements, and the balance sheet of the fourth one ends it a day before the other two
    MISMATCHED_PERIOD_ENDS.name: SessionRecipe.for_edge_case(
        MISMATCHED_PERIOD_ENDS,
        data_requests=(
            DataRequest(
                data_block=FundamentalsDataBlock,
                symbol='TER',
            ),
        ),
        kept_records_end_date=datetime.date(2012, 6, 30),
        kept_records_start_date=datetime.date(2010, 7, 1),
    ),
    # JNJ's yearly cash flow statements start years after its yearly income statements and balance sheets
    MISSING_CASH_FLOW_STATEMENTS.name: SessionRecipe.for_edge_case(
        MISSING_CASH_FLOW_STATEMENTS,
        data_requests=(
            DataRequest(
                data_block=FundamentalsDataBlock,
                period='annual',
                symbol='JNJ',
            ),
        ),
        kept_records_end_date=datetime.date(1990, 12, 31),
        kept_records_start_date=datetime.date(1985, 1, 1),
    ),
    # derived, as no company's statements of the same filing were found to have different fiscal periods: MSFT's
    # quarterly statements of 2023, with the latest income statement's fiscal period null
    MISSING_FISCAL_PERIOD.name: SessionRecipe.for_edge_case(
        MISSING_FISCAL_PERIOD,
        data_requests=(
            DataRequest(
                data_block=FundamentalsDataBlock,
                symbol='MSFT',
            ),
        ),
        kept_records_end_date=datetime.date(2023, 12, 31),
        kept_records_start_date=datetime.date(2023, 1, 1),
        record_derivations={
            INCOME_STATEMENT_PATH: functools.partial(
                RecordDerivations.null_latest_record_field,
                field_name='period',
            ),
        },
    ),
    # derived, as the only company found with filings missing their income statement has none at all: MSFT's quarterly
    # statements of 2023, without the latest income statement
    MISSING_INCOME_STATEMENT.name: SessionRecipe.for_edge_case(
        MISSING_INCOME_STATEMENT,
        data_requests=(
            DataRequest(
                data_block=FundamentalsDataBlock,
                symbol='MSFT',
            ),
        ),
        kept_records_end_date=datetime.date(2023, 12, 31),
        kept_records_start_date=datetime.date(2023, 1, 1),
        record_derivations={
            INCOME_STATEMENT_PATH: RecordDerivations.drop_latest_record,
        },
    ),
    # derived, as no company's dividends were found to change their type between records: MSFT's dividends of 2023,
    # with the latest one's dividend written as text
    MIXED_TYPE_DIVIDENDS.name: SessionRecipe.for_edge_case(
        MIXED_TYPE_DIVIDENDS,
        data_requests=(
            DataRequest(
                data_block=DividendsDataBlock,
                symbol='MSFT',
            ),
        ),
        kept_records_end_date=datetime.date(2023, 12, 31),
        kept_records_start_date=datetime.date(2023, 1, 1),
        record_derivations={
            DIVIDENDS_PATH: functools.partial(
                RecordDerivations.quote_latest_record_field,
                field_name='dividend',
            ),
        },
    ),
    # 688836.SS, listed recently, has no filing date in any of its yearly statements, nor in one of its two quarterly
    # filings, so the provider omits its fundamental data of both periods
    NEW_COMPANY_NULL_FILING_DATES.name: SessionRecipe.for_edge_case(
        NEW_COMPANY_NULL_FILING_DATES,
        data_requests=(
            DataRequest(
                data_block=FundamentalsDataBlock,
                period='annual',
                symbol='688836.SS',
            ),
            DataRequest(
                data_block=FundamentalsDataBlock,
                symbol='688836.SS',
            ),
        ),
    ),
    # NACON.PA's quarterly statements of its half-year ended on 2018-09-30 have no filing date
    NULL_FILING_DATE.name: SessionRecipe.for_edge_case(
        NULL_FILING_DATE,
        data_requests=(
            DataRequest(
                data_block=FundamentalsDataBlock,
                symbol='NACON.PA',
            ),
        ),
        kept_records_end_date=datetime.date(2019, 12, 31),
        kept_records_start_date=datetime.date(2017, 7, 1),
    ),
    # derived, as no company's prices were found without a date: MSFT's prices of June 2021, with the date of its
    # latest unadjusted prices null
    NULL_MARKET_DATE.name: SessionRecipe.for_edge_case(
        NULL_MARKET_DATE,
        data_requests=(
            DataRequest(
                data_block=MarketDailyDataBlock,
                symbol='MSFT',
            ),
        ),
        kept_records_end_date=datetime.date(2021, 6, 30),
        kept_records_start_date=datetime.date(2021, 6, 1),
        record_derivations={
            MARKET_DATA_DAILY_UNADJUSTED_PATH: functools.partial(
                RecordDerivations.null_latest_record_field,
                field_name='date',
            ),
        },
    ),
    # derived, as no company's statements without a filing date were found to have a dated income statement: MSFT's
    # quarterly statements of 2023, with the filing dates of its balance sheets and its latest cash flow statement null
    NULL_OPTIONAL_STATEMENT_FILING_DATES.name: SessionRecipe.for_edge_case(
        NULL_OPTIONAL_STATEMENT_FILING_DATES,
        data_requests=(
            DataRequest(
                data_block=FundamentalsDataBlock,
                symbol='MSFT',
            ),
        ),
        kept_records_end_date=datetime.date(2023, 12, 31),
        kept_records_start_date=datetime.date(2023, 1, 1),
        record_derivations={
            BALANCE_SHEET_STATEMENT_PATH: functools.partial(
                RecordDerivations.null_every_record_field,
                field_name='filingDate',
            ),
            CASH_FLOW_STATEMENT_PATH: functools.partial(
                RecordDerivations.null_latest_record_field,
                field_name='filingDate',
            ),
        },
    ),
    # CMO.AX's statements are dated as filed on the last day of their periods
    PLACEHOLDER_FILING_DATES.name: SessionRecipe.for_edge_case(
        PLACEHOLDER_FILING_DATES,
        data_requests=(
            DataRequest(
                data_block=FundamentalsDataBlock,
                symbol='CMO.AX',
            ),
        ),
    ),
    # no company is listed under the unknown symbol, which the paid plan answers with no data of any type
    UNKNOWN_SYMBOL_EDGE_CASE.name: SessionRecipe.for_edge_case(
        UNKNOWN_SYMBOL_EDGE_CASE,
        data_requests=(
            DataRequest(
                data_block=MarketDailyDataBlock,
                expected_error_class=IdentifierNotFoundError,
                symbol=UNKNOWN_SYMBOL,
            ),
            DataRequest(
                data_block=FundamentalsDataBlock,
                period='annual',
                symbol=UNKNOWN_SYMBOL,
            ),
            DataRequest(
                data_block=FundamentalsDataBlock,
                symbol=UNKNOWN_SYMBOL,
            ),
            DataRequest(
                data_block=DividendsDataBlock,
                symbol=UNKNOWN_SYMBOL,
            ),
            DataRequest(
                data_block=SplitsDataBlock,
                symbol=UNKNOWN_SYMBOL,
            ),
        ),
    ),
}


class RecordingHttpClient(HttpClient):
    """
    HTTP client that records every exchange with the live web service, in the format the mock answers from.

    Attributes
    ----------
    recorded_exchanges
        The responses received for each request, in the order received, by the request's key
    """

    def __init__(
        self,
        **options: typing.Any,
    ):
        super().__init__(**options)
        self.recorded_exchanges: dict[RequestKey, dict[str, typing.Any]] = {}

    def _open_request(
        self,
        request: urllib.request.Request,
        *,
        follow_redirects: bool,
    ) -> urllib.response.addinfourl:
        """
        Open a request on the live web service, recording its response before returning it.

        Parameters
        ----------
        request
            The request to open
        follow_redirects
            Whether to follow redirects

        Returns
        -------
        The open response, holding the recorded body

        Raises
        ------
        urllib.error.HTTPError
            For an error status, carrying the recorded body
        """
        try:
            with super()._open_request(
                request,
                follow_redirects=follow_redirects,
            ) as live_response:
                status = live_response.status
                headers = live_response.headers
                body = live_response.read()
        except urllib.error.HTTPError as http_error:
            error_body = http_error.read()
            self._record_exchange(
                request,
                http_error.code,
                http_error.headers,
                error_body,
            )

            raise urllib.error.HTTPError(
                request.full_url,
                http_error.code,
                http_error.reason,
                http_error.headers,
                io.BytesIO(error_body),
            ) from http_error

        self._record_exchange(
            request,
            status,
            headers,
            body,
        )

        return urllib.response.addinfourl(
            io.BytesIO(body),
            headers,
            request.full_url,
            status,
        )

    def _record_exchange(
        self,
        request: urllib.request.Request,
        status: int,
        headers: email.message.Message,
        body: bytes,
    ) -> None:
        """
        Record a response, after any earlier ones received for the same request.

        Parameters
        ----------
        request
            The request answered
        status
            The response's status
        headers
            The response's headers
        body
            The response's body
        """
        url_parts = urllib.parse.urlsplit(request.full_url)
        params = dict(
            urllib.parse.parse_qsl(
                url_parts.query,
                keep_blank_values=True,
            )
        )
        request_key = build_request_key(
            url_parts.path,
            params,
        )
        exchange = self.recorded_exchanges.setdefault(
            request_key,
            {
                'request': {
                    'path': url_parts.path,
                    'params': params,
                },
                'responses': [],
            },
        )
        recorded_response: RecordedResponse = {
            'status': status,
            'headers': {
                header_name: headers[header_name]
                for header_name in RECORDED_HEADER_NAMES
                if headers[header_name] is not None
            },
            'body': body.decode('utf-8'),
        }
        exchange['responses'].append(recorded_response)


class RecordingFinancialModelingPrepClient(financial_modeling_prep.FinancialModelingPrepClient):
    """
    The production client, recording its exchanges through a `RecordingHttpClient`.
    """

    _http_client_class = RecordingHttpClient


class RecordingFinancialModelingPrep(financial_modeling_prep.FinancialModelingPrep):
    """
    The production provider, recording its exchanges through a `RecordingFinancialModelingPrepClient`.
    """

    _financial_modeling_prep_client = RecordingFinancialModelingPrepClient


def anonymize_session(
    exchanges: typing.Iterable[dict[str, typing.Any]],
    recipe: SessionRecipe,
) -> dict[str, typing.Any]:
    """
    Anonymize the recorded exchanges of a session.

    Parameters
    ----------
    exchanges
        The recorded exchanges
    recipe
        The recipe the session was recorded with

    Returns
    -------
    The session, ready to be saved

    Raises
    ------
    ValueError
        When a response can't be anonymized, or still mentions a real symbol after anonymizing it
    """
    symbol_anonymizations = {
        **API_KEY_VALIDATION_SYMBOL_ANONYMIZATIONS,
        **recipe.symbol_anonymizations,
    }
    anonymization = Anonymization(
        kept_records_end_date=recipe.kept_records_end_date,
        kept_records_start_date=recipe.kept_records_start_date,
        money_factors=build_random_walk_factors(
            seed_name='money',
            scale=MONEY_FACTOR_SCALE,
            daily_volatility=MONEY_FACTOR_DAILY_VOLATILITY,
            daily_reversion=MONEY_FACTOR_DAILY_REVERSION,
        ),
        price_factors=build_random_walk_factors(
            seed_name='price',
            scale=PRICE_FACTOR_SCALE,
            daily_volatility=PRICE_FACTOR_DAILY_VOLATILITY,
            daily_reversion=PRICE_FACTOR_DAILY_REVERSION,
        ),
        symbol_anonymizations=symbol_anonymizations,
        volume_factors=build_random_walk_factors(
            seed_name='volume',
            scale=VOLUME_FACTOR_SCALE,
            daily_volatility=VOLUME_FACTOR_DAILY_VOLATILITY,
            daily_reversion=VOLUME_FACTOR_DAILY_REVERSION,
        ),
    )
    anonymized_exchanges = [
        _anonymize_exchange(
            exchange,
            anonymization,
        )
        for exchange in exchanges
    ]
    real_symbols = [
        symbol
        for (symbol, anonymized_symbol) in symbol_anonymizations.items()
        if symbol != anonymized_symbol
    ]
    leaked_symbols = {
        real_symbol
        for exchange in anonymized_exchanges
        for response in exchange['responses']
        for real_symbol in real_symbols
        if real_symbol in response['body']
    }
    if leaked_symbols:
        msg = f"The anonymized responses still mention {sorted(leaked_symbols)}"

        raise ValueError(msg)

    return {
        'exchanges': anonymized_exchanges,
    }


def build_random_walk_factors(
    *,
    seed_name: str,
    scale: float,
    daily_volatility: float,
    daily_reversion: float,
) -> dict[datetime.date, float]:
    """
    Generate a factor for each of the anonymized dates, following a mean reverting random walk of its logarithm.

    The walk goes forward from `RANDOM_WALK_START_DATE`, and backward from its first day, each way with a generator of
    its own, so the factors of each date stay the same whatever the anonymized dates' start.

    Parameters
    ----------
    seed_name
        The name the random walk's generators are seeded with, along with `RANDOM_SEED`, so each walk is the same
        whatever the others
    scale
        The factor the random walk starts at, and reverts to
    daily_volatility
        The standard deviation of each day's random step of the factor's logarithm
    daily_reversion
        The fraction of its distance to the scale's logarithm the factor's logarithm goes back each day

    Returns
    -------
    The factor of each date
    """
    forward_distances = _walk_logarithm_distances(
        random.Random(f"{RANDOM_SEED}-{seed_name}"),    # noqa: S311  not cryptographic
        day_count=(ANONYMIZED_DATES_END_DATE - RANDOM_WALK_START_DATE).days + 1,
        daily_volatility=daily_volatility,
        daily_reversion=daily_reversion,
        start_distance=0.0,
    )
    backward_distances = _walk_logarithm_distances(
        random.Random(f"{RANDOM_SEED}-{seed_name}-backward"),    # noqa: S311  not cryptographic
        day_count=(RANDOM_WALK_START_DATE - ANONYMIZED_DATES_START_DATE).days,
        daily_volatility=daily_volatility,
        daily_reversion=daily_reversion,
        start_distance=forward_distances[0],
    )
    forward_factors = {
        RANDOM_WALK_START_DATE + datetime.timedelta(days=day_number): scale * math.exp(logarithm_distance)
        for (day_number, logarithm_distance) in enumerate(forward_distances)
    }
    backward_factors = {
        RANDOM_WALK_START_DATE - datetime.timedelta(days=day_number + 1): scale * math.exp(logarithm_distance)
        for (day_number, logarithm_distance) in enumerate(backward_distances)
    }

    return {
        **backward_factors,
        **forward_factors,
    }


def derive_session(
    session: dict[str, typing.Any],
    recipe: SessionRecipe,
) -> dict[str, typing.Any]:
    """
    Derive a session's problem from its anonymized exchanges, by its recipe's record derivations.

    Parameters
    ----------
    session
        The anonymized session
    recipe
        The recipe the session was recorded with

    Returns
    -------
    The session, with the records of the successful responses of each derived path derived
    """
    return {
        'exchanges': [
            _derive_exchange(
                exchange,
                recipe.record_derivations,
            )
            for exchange in session['exchanges']
        ],
    }


def main() -> None:
    """
    Record the session named in the command line from the live web service, and save it anonymized.
    """
    argument_parser = argparse.ArgumentParser(
        description="Record an anonymized Financial Modeling Prep session for the provider's mock",
    )
    argument_parser.add_argument(
        'session_name',
        choices=sorted(SESSION_RECIPES),
        help=f"The session to record, with an API key of its plan in {API_KEY_ENVIRONMENT_VARIABLE}",
    )
    arguments = argument_parser.parse_args()
    logging.basicConfig(level=logging.INFO)

    recipe = SESSION_RECIPES[arguments.session_name]
    exchanges = record_session(
        recipe,
        api_key=os.environ[API_KEY_ENVIRONMENT_VARIABLE],
    )
    anonymized_session = anonymize_session(
        exchanges,
        recipe,
    )
    derived_session = derive_session(
        anonymized_session,
        recipe,
    )
    session_path = pathlib.Path(__file__).parent / recipe.session_file_name
    session_path.parent.mkdir(exist_ok=True)
    with session_path.open('wb') as session_file:
        pickle.dump(
            derived_session,
            session_file,
        )


def record_session(
    recipe: SessionRecipe,
    *,
    api_key: str,
) -> list[dict[str, typing.Any]]:
    """
    Record the exchanges of a session with the live web service.

    Parameters
    ----------
    recipe
        The recipe of the session
    api_key
        The live API key of an account with the session's plan

    Returns
    -------
    The recorded exchanges, of every request made

    Raises
    ------
    ValueError
        When the API key is rejected
    """
    validating_provider = RecordingFinancialModelingPrep(api_key=api_key)
    if not validating_provider.validate_api_key():
        msg = f"The API key in {API_KEY_ENVIRONMENT_VARIABLE} was rejected"

        raise ValueError(msg)

    requesting_providers = []
    for data_request in recipe.data_requests:
        requesting_provider = RecordingFinancialModelingPrep(api_key=api_key)
        _request_data(
            requesting_provider,
            data_request,
        )
        requesting_providers.append(requesting_provider)

    # the first exchange of each request is kept, as a later provider making it again only repeats it
    recorded_exchanges: dict[RequestKey, dict[str, typing.Any]] = {}
    for provider in (
        validating_provider,
        *requesting_providers,
    ):
        for (request_key, exchange) in provider.client._http_client.recorded_exchanges.items():
            recorded_exchanges.setdefault(
                request_key,
                exchange,
            )

    return list(recorded_exchanges.values())


def _add_step_after_reverting(
    previous_distance: float,
    logarithm_step: float,
    *,
    daily_reversion: float,
) -> float:
    """
    Calculate a day's distance of a factor's logarithm to its scale's, in a mean reverting random walk.

    Parameters
    ----------
    previous_distance
        The previous day's distance
    logarithm_step
        The day's random step
    daily_reversion
        The fraction of the previous day's distance the day goes back

    Returns
    -------
    What's left of the previous day's distance after reverting, plus the day's step
    """
    return previous_distance * (1.0 - daily_reversion) + logarithm_step


def _anonymize_body(
    path: str,
    body: str,
    anonymization: Anonymization,
) -> str:
    """
    Anonymize the records of a successful response's body, writing them back the way the web service does.

    Parameters
    ----------
    path
        The path of the requested endpoint
    body
        The response's body
    anonymization
        How to anonymize the session's responses

    Returns
    -------
    The anonymized body
    """
    records = json.loads(body)
    kept_records = (
        [
            record
            for record in records
            if (
                anonymization.kept_records_start_date
                <= _read_record_date(record)
                <= anonymization.kept_records_end_date
            )
        ]
        if path in TRIMMED_PATHS
        else records
    )
    field_decimals = _find_usual_field_decimals(kept_records)
    anonymized_records = [
        _anonymize_record(
            path,
            record,
            anonymization,
            field_decimals,
        )
        for record in kept_records
    ]

    # the web service writes its JSON indented by 2 spaces, and its integral numbers without decimals
    return json.dumps(
        anonymized_records,
        indent=2,
    )


def _anonymize_exchange(
    exchange: dict[str, typing.Any],
    anonymization: Anonymization,
) -> dict[str, typing.Any]:
    """
    Anonymize a recorded exchange's request parameters, and the bodies of its successful responses.

    Parameters
    ----------
    exchange
        The recorded exchange
    anonymization
        How to anonymize the session's responses

    Returns
    -------
    The anonymized exchange
    """
    path = exchange['request']['path']

    return {
        'request': {
            'path': path,
            'params': {
                param_name: (
                    _anonymize_symbol(
                        param_value,
                        anonymization,
                    )
                    if param_name == 'symbol'
                    else param_value
                )
                for (param_name, param_value) in exchange['request']['params'].items()
            },
        },
        'responses': [
            {
                **response,
                'body': (
                    _anonymize_body(
                        path,
                        response['body'],
                        anonymization,
                    )
                    if response['status'] == 200
                    else response['body']
                ),
            }
            for response in exchange['responses']
        ],
    }


def _anonymize_record(
    path: str,
    record: dict[str, typing.Any],
    anonymization: Anonymization,
    field_decimals: dict[str, int],
) -> dict[str, typing.Any]:
    """
    Anonymize a record's values, rederiving the derived fields from the anonymized fields they're derived from.

    Parameters
    ----------
    path
        The path of the requested endpoint
    record
        The record
    anonymization
        How to anonymize the session's responses
    field_decimals
        The decimals each scaled price keeps, by its field name

    Returns
    -------
    The anonymized record, with its fields in their original order
    """
    anonymized_record = {
        field_name: _anonymize_value(
            path,
            field_name,
            value,
            record,
            anonymization,
            field_decimals,
        )
        for (field_name, value) in record.items()
    }
    rederived_values = {
        field_name: _round_to_decimals(
            anonymized_record[base_field_name] * record[field_name] / record[base_field_name],
            field_decimals.get(
                field_name,
                DEFAULT_PRICE_DECIMALS,
            ),
        )
        for (field_name, base_field_name) in DERIVED_FIELD_BASE_NAMES.items()
        # a zero base has no ratio to keep
        if record.get(base_field_name, 0) != 0
        and field_name in record
    }

    return {
        **anonymized_record,
        **rederived_values,
    }


def _anonymize_symbol(
    symbol: str,
    anonymization: Anonymization,
) -> str:
    """
    Replace a symbol with its anonymized one.

    Parameters
    ----------
    symbol
        The symbol
    anonymization
        How to anonymize the session's responses

    Returns
    -------
    The anonymized symbol

    Raises
    ------
    ValueError
        When the symbol has no anonymized one
    """
    anonymized_symbol = anonymization.symbol_anonymizations.get(symbol)
    if anonymized_symbol is None:
        msg = f"The symbol {symbol} has no anonymized symbol to replace it with"

        raise ValueError(msg)

    return anonymized_symbol


def _anonymize_value(
    path: str,
    field_name: str,
    value: typing.Any,
    record: dict[str, typing.Any],
    anonymization: Anonymization,
    field_decimals: dict[str, int],
) -> typing.Any:
    """
    Anonymize a record's value, by its field.

    Parameters
    ----------
    path
        The path of the requested endpoint
    field_name
        The name of the value's field
    value
        The value
    record
        The record holding the value
    anonymization
        How to anonymize the session's responses
    field_decimals
        The decimals each scaled price keeps, by its field name

    Returns
    -------
    The anonymized value

    Raises
    ------
    ValueError
        When the value is a number of a field the anonymization doesn't know
    """
    if field_name == 'symbol':

        return _anonymize_symbol(
            value,
            anonymization,
        )

    if field_name == 'cik':

        return ANONYMIZED_CIK

    if field_name == 'name':

        return ANONYMIZED_COMPANY_NAME

    if (
        isinstance(value, bool)
        or not isinstance(
            value,
            (
                float,
                int,
            ),
        )
        or field_name in RATIO_FIELD_NAMES
    ):

        return value

    record_date = _read_record_date(record)
    if field_name in PRICE_FIELD_NAMES:
        price_factor = _read_factor(
            anonymization.price_factors,
            record_date,
        )

        return _round_to_decimals(
            value * price_factor,
            field_decimals.get(
                field_name,
                DEFAULT_PRICE_DECIMALS,
            ),
        )

    if field_name in VOLUME_FIELD_NAMES:
        volume_factor = _read_factor(
            anonymization.volume_factors,
            record_date,
        )

        return _round_to_significant_digits_of(
            value * volume_factor,
            value,
        )

    if field_name in SHARE_COUNT_FIELD_NAMES:

        return _round_to_significant_digits_of(
            value * SHARE_COUNT_FACTOR,
            value,
        )

    if (
        field_name not in PER_SHARE_FIELD_NAMES
        and path not in STATEMENT_PATHS
    ):
        msg = f"The {path} response holds the number field {field_name}, which the anonymization doesn't know"

        raise ValueError(msg)

    money_factor = _read_factor(
        anonymization.money_factors,
        record_date,
    )
    if field_name in PER_SHARE_FIELD_NAMES:

        return _round_to_decimals(
            value * money_factor / SHARE_COUNT_FACTOR,
            field_decimals.get(
                field_name,
                DEFAULT_PRICE_DECIMALS,
            ),
        )

    return _round_to_significant_digits_of(
        value * money_factor,
        value,
    )


def _derive_body(
    body: str,
    record_derivation: RecordDerivation,
) -> str:
    """
    Derive the records of a successful response's body, writing them back the way the web service does.

    Parameters
    ----------
    body
        The response's body
    record_derivation
        The derivation of its records

    Returns
    -------
    The derived body
    """
    derived_records = record_derivation(
        json.loads(body)
    )

    return json.dumps(
        derived_records,
        indent=2,
    )


def _derive_exchange(
    exchange: dict[str, typing.Any],
    record_derivations: dict[str, RecordDerivation],
) -> dict[str, typing.Any]:
    """
    Derive the records of a recorded exchange's successful responses, if its path has a derivation.

    Parameters
    ----------
    exchange
        The recorded exchange
    record_derivations
        The derivation of the records of each derived path

    Returns
    -------
    The derived exchange, or the same exchange when its path has no derivation
    """
    record_derivation = record_derivations.get(exchange['request']['path'])
    if record_derivation is None:

        return exchange

    return {
        **exchange,
        'responses': [
            {
                **response,
                'body': (
                    _derive_body(
                        response['body'],
                        record_derivation,
                    )
                    if response['status'] == 200
                    else response['body']
                ),
            }
            for response in exchange['responses']
        ],
    }


def _find_usual_field_decimals(
    records: list[dict[str, typing.Any]],
) -> dict[str, int]:
    """
    Find the decimals the web service most often gives each field's numbers with decimals.

    Parameters
    ----------
    records
        The records of a response

    Returns
    -------
    The most usual decimals of each field with any number with decimals, by the field's name
    """
    field_decimal_counts: dict[str, collections.Counter[int]] = collections.defaultdict(collections.Counter)
    for record in records:
        for (field_name, value) in record.items():
            value_text = repr(value)
            if (
                isinstance(value, float)
                and '.' in value_text
                and 'e' not in value_text
            ):
                field_decimal_counts[field_name][len(value_text.split('.')[1])] += 1

    return {
        field_name: decimal_counts.most_common(1)[0][0]
        for (field_name, decimal_counts) in field_decimal_counts.items()
    }


def _read_factor(
    factors: dict[datetime.date, float],
    factor_date: datetime.date,
) -> float:
    """
    Read the factor of a date.

    Parameters
    ----------
    factors
        The factor of each anonymized date
    factor_date
        The date

    Returns
    -------
    The date's factor

    Raises
    ------
    ValueError
        When the date is outside the anonymized dates
    """
    factor = factors.get(factor_date)
    if factor is None:
        msg = " ".join([
            f"The value of {factor_date} can't be anonymized, as it's outside the anonymized dates,",
            f"{ANONYMIZED_DATES_START_DATE} to {ANONYMIZED_DATES_END_DATE}",
        ])

        raise ValueError(msg)

    return factor


def _read_record_date(
    record: dict[str, typing.Any],
) -> datetime.date:
    """
    Read the date a record is about.

    Parameters
    ----------
    record
        The record

    Returns
    -------
    The date of its ``date`` field
    """
    return datetime.date.fromisoformat(record['date'][:10])


def _request_data(
    provider: RecordingFinancialModelingPrep,
    data_request: DataRequest,
) -> None:
    """
    Make a data request to the provider, checking it fails only if expected to, and with the expected error.

    Parameters
    ----------
    provider
        The recording provider
    data_request
        The data request

    Raises
    ------
    DataCuratorError
        When the request fails with an error other than the expected one
    ValueError
        When the request succeeds despite being expected to fail
    """
    configuration = Configuration(
        start_date=HAPPY_PATH_START_DATE,
        end_date=HAPPY_PATH_END_DATE,
        period=data_request.period,
        identifiers=(
            data_request.symbol,
        ),
        columns=(
            'm_close',
        ),
    )
    try:
        provider.get_data_block_data(
            main_identifier=data_request.symbol,
            data_block=data_request.data_block,
            configuration=configuration,
        )
    except DataCuratorError as error:
        if type(error) is not data_request.expected_error_class:

            raise

        msg = f"Recorded the expected {type(error).__name__} of {data_request}"
        logging.getLogger(__name__).info(msg)

        return

    if data_request.expected_error_class is not None:
        msg = f"Expected {data_request} to fail, but it succeeded"

        raise ValueError(msg)


def _round_to_decimals(
    value: float,
    decimals: int,
) -> float | int:
    """
    Round a number to some decimals, written as an integer when it has none left, like the web service writes it.

    Parameters
    ----------
    value
        The number
    decimals
        The decimals to keep

    Returns
    -------
    The rounded number
    """
    rounded_value = round(
        value,
        decimals,
    )
    if rounded_value.is_integer():

        return int(rounded_value)

    return rounded_value


def _round_to_significant_digits_of(
    value: float,
    original_value: int,
) -> int:
    """
    Round a scaled integer to the significant digits of the original one, like amounts reported in millions.

    Parameters
    ----------
    value
        The scaled number
    original_value
        The integer it was scaled from

    Returns
    -------
    The rounded integer
    """
    significant_digits = len(
        str(abs(original_value)).rstrip('0')
    )
    if significant_digits < 1:

        return 0

    return int(
        float(f'{value:.{significant_digits}g}')
    )


def _walk_logarithm_distances(
    random_generator: random.Random,
    *,
    day_count: int,
    daily_volatility: float,
    daily_reversion: float,
    start_distance: float,
) -> list[float]:
    """
    Walk a factor's logarithm's distance to its scale's, in a mean reverting random walk, for some days.

    Parameters
    ----------
    random_generator
        The generator of the random steps
    day_count
        The days to walk
    daily_volatility
        The standard deviation of each day's random step
    daily_reversion
        The fraction of its distance the walk goes back each day
    start_distance
        The distance of the day before the first day walked

    Returns
    -------
    The distance of each day walked, in the order walked
    """
    logarithm_steps = [
        random_generator.gauss(
            0.0,
            daily_volatility,
        )
        for _day_number in range(day_count)
    ]
    logarithm_distances = itertools.accumulate(
        logarithm_steps,
        functools.partial(
            _add_step_after_reverting,
            daily_reversion=daily_reversion,
        ),
        initial=start_distance,
    )

    # the start distance is the day before the first one walked
    return list(logarithm_distances)[1:]


if __name__ == '__main__':
    main()
