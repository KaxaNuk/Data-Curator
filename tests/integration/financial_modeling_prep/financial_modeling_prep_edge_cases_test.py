"""
Integration tests for the Financial Modeling Prep data provider with the problems found in the web service's data.

Each edge case of the `financial_modeling_prep_mock` fixture module is recorded from a real company whose data shows
the problem, or derived from one when no real company's data was found with it, anonymized under a symbol of its
own, and answered for the paid plan's API key along with its happy path session.

The tests of the problems the provider handles check how it handles them. The tests of the problems it doesn't handle
yet pin what it currently does with them, so the change is noticed when they get handled, and say so in a comment.
"""

import datetime
import decimal
import logging

import pytest

from kaxanuk.data_curator.data_blocks.dividends import DividendsDataBlock
from kaxanuk.data_curator.data_blocks.fundamentals import (
    FundamentalDataRow,
    FundamentalsDataBlock,
)
from kaxanuk.data_curator.data_blocks.market_daily import MarketDailyDataBlock
from kaxanuk.data_curator.data_blocks.splits import SplitsDataBlock
from kaxanuk.data_curator.exceptions import (
    IdentifierNotFoundError,
    IdentifierUnprocessableDataError,
)
from .fixtures import financial_modeling_prep_mock
from .fixtures.financial_modeling_prep_mock import (
    ALL_NULL_FIELD,
    ANNUAL_CONFIGURATION,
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
    FREQUENCY_CHANGE,
    HALF_YEARLY_REPORTS,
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
    QUARTERLY_CONFIGURATION,
    UNKNOWN_SYMBOL,
)


@pytest.fixture
def provider() -> financial_modeling_prep_mock.FinancialModelingPrep:
    """
    Create a new mocked provider with the paid plan's API key, answered from the paid plan's sessions.
    """
    return financial_modeling_prep_mock.FinancialModelingPrep(api_key=PAID_PLAN_API_KEY)


def find_logged_messages(
    caplog: pytest.LogCaptureFixture,
    level: int,
    text: str,
) -> list[str]:
    """
    Find the messages logged at a level that contain a text.

    Parameters
    ----------
    caplog
        The fixture that captured the logs
    level
        The level of the messages
    text
        The text the messages contain

    Returns
    -------
    The messages found, in the order logged
    """
    return [
        log_record.getMessage()
        for log_record in caplog.records
        if log_record.levelno == level
        and text in log_record.getMessage()
    ]


class TestGetDividendData:
    def test_duplicate_ex_dividend_dates_return_no_rows(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=DUPLICATE_EX_DIVIDEND_DATES.symbol,
            data_block=DividendsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )

        assert result.rows == {}

    def test_duplicate_ex_dividend_dates_are_logged_as_error(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            provider.get_data_block_data(
                main_identifier=DUPLICATE_EX_DIVIDEND_DATES.symbol,
                data_block=DividendsDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )
        error_messages = find_logged_messages(
            caplog,
            logging.ERROR,
            'duplicate ex-dividend dates',
        )

        assert len(error_messages) == 1

    def test_empty_optional_dates_are_none(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=EMPTY_DIVIDEND_DATES.symbol,
            data_block=DividendsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        dividend_row = result.rows['2023-06-30']
        optional_dates = (
            dividend_row.declaration_date,
            dividend_row.record_date,
            dividend_row.payment_date,
        )

        assert optional_dates == (None, None, None)

    def test_empty_ex_dividend_date_returns_no_rows(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=EMPTY_EX_DIVIDEND_DATE.symbol,
            data_block=DividendsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )

        assert result.rows == {}

    def test_empty_ex_dividend_date_is_logged_as_error(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            provider.get_data_block_data(
                main_identifier=EMPTY_EX_DIVIDEND_DATE.symbol,
                data_block=DividendsDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )
        error_messages = find_logged_messages(
            caplog,
            logging.ERROR,
            "can't be processed",
        )

        assert len(error_messages) == 1

    def test_inconsistently_adjusted_dividends_are_kept_as_given(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        # pins the current behaviour: the provider doesn't detect a split-adjusted dividend whose ratio to its
        # dividend changes with no split between them yet
        result = provider.get_data_block_data(
            main_identifier=INCONSISTENT_ADJUSTED_DIVIDENDS.symbol,
            data_block=DividendsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        dividends_by_date = {
            ex_dividend_date: (
                dividend_row.dividend,
                dividend_row.dividend_split_adjusted,
            )
            for (ex_dividend_date, dividend_row) in result.rows.items()
            if ex_dividend_date in {
                '2020-06-17',
                '2020-09-18',
                '2020-12-18',
            }
        }
        expected_dividends_by_date = {
            '2020-06-17': (
                decimal.Decimal('0.76'),
                decimal.Decimal('0.76'),
            ),
            '2020-09-18': (
                decimal.Decimal('0.56'),
                decimal.Decimal('0.48'),
            ),
            '2020-12-18': (
                decimal.Decimal('0.56'),
                decimal.Decimal('0.56'),
            ),
        }

        assert dividends_by_date == expected_dividends_by_date

    def test_late_declared_dividend_is_kept_as_given(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        # pins the current behaviour: the provider doesn't detect a dividend declared after its ex-dividend date yet
        result = provider.get_data_block_data(
            main_identifier=LATE_DECLARED_DIVIDENDS.symbol,
            data_block=DividendsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        expected_declaration_date = datetime.date(2021, 3, 2)

        assert result.rows['2021-03-01'].declaration_date == expected_declaration_date

    def test_mixed_type_dividends_return_no_rows(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=MIXED_TYPE_DIVIDENDS.symbol,
            data_block=DividendsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )

        assert result.rows == {}

    def test_mixed_type_dividends_are_logged_as_error(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            provider.get_data_block_data(
                main_identifier=MIXED_TYPE_DIVIDENDS.symbol,
                data_block=DividendsDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )
        error_messages = find_logged_messages(
            caplog,
            logging.ERROR,
            "can't be processed",
        )

        assert len(error_messages) == 1

    def test_unknown_symbol_returns_no_rows(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=UNKNOWN_SYMBOL,
            data_block=DividendsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )

        assert result.rows == {}

    def test_unknown_symbol_is_logged_as_warning(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            provider.get_data_block_data(
                main_identifier=UNKNOWN_SYMBOL,
                data_block=DividendsDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )
        warning_messages = find_logged_messages(
            caplog,
            logging.WARNING,
            'returned no data',
        )

        assert len(warning_messages) == 1


class TestGetFundamentalData:
    def test_all_null_field_returns_no_rows(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=ALL_NULL_FIELD.symbol,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )

        assert result.rows == {}

    def test_all_null_field_is_logged_as_error(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            provider.get_data_block_data(
                main_identifier=ALL_NULL_FIELD.symbol,
                data_block=FundamentalsDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )
        error_messages = find_logged_messages(
            caplog,
            logging.ERROR,
            'treasuryStock',
        )

        assert len(error_messages) == 1

    def test_discrepant_filing_is_emptied(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=DISCREPANT_FILINGS.symbol,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        emptied_rows = {
            filing_date: fundamental_row.income_statement is None
            for (filing_date, fundamental_row) in result.rows.items()
        }
        expected = {
            '2025-08-08': True,
            '2025-08-21': False,
            '2025-11-14': False,
            '2026-03-31': False,
            '2026-05-15': False,
            '2026-08-14': False,
            '2026-11-16': False,
        }

        assert emptied_rows == expected

    def test_discrepant_filing_row_keeps_the_matching_values(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        # its statements only have different accepted dates
        result = provider.get_data_block_data(
            main_identifier=DISCREPANT_FILINGS.symbol,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        expected = FundamentalDataRow(
            accepted_date=None,
            balance_sheet=None,
            cash_flow=None,
            income_statement=None,
            filing_date=datetime.date(2025, 8, 8),
            fiscal_period='Q1',
            fiscal_year=2025,
            period_end_date=datetime.date(2025, 3, 31),
            reported_currency='USD',
        )

        assert result.rows['2025-08-08'] == expected

    def test_discrepant_filing_is_logged_as_error(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            provider.get_data_block_data(
                main_identifier=DISCREPANT_FILINGS.symbol,
                data_block=FundamentalsDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )
        error_messages = find_logged_messages(
            caplog,
            logging.ERROR,
            '2025-08-08|2025-03-31',
        )

        assert len(error_messages) == 1

    def test_duplicate_filings_return_no_rows(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=DUPLICATE_FILINGS.symbol,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )

        assert result.rows == {}

    def test_duplicate_filings_are_logged_as_error(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            provider.get_data_block_data(
                main_identifier=DUPLICATE_FILINGS.symbol,
                data_block=FundamentalsDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )
        error_messages = find_logged_messages(
            caplog,
            logging.ERROR,
            '2025-02-25|2024-12-31',
        )

        assert len(error_messages) == 1

    def test_early_balance_sheets_are_omitted(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        # their filing dates can't be right, so there's no known date to empty a row on
        result = provider.get_data_block_data(
            main_identifier=EARLY_BALANCE_SHEETS.symbol,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        emptied_rows = {
            filing_date: fundamental_row.income_statement is None
            for (filing_date, fundamental_row) in result.rows.items()
        }
        expected = {
            '2022-05-09': False,
            '2022-08-04': False,
            '2022-11-07': False,
            '2023-02-27': False,
        }

        assert emptied_rows == expected

    def test_early_balance_sheets_are_logged_as_error(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            provider.get_data_block_data(
                main_identifier=EARLY_BALANCE_SHEETS.symbol,
                data_block=FundamentalsDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )
        error_messages = find_logged_messages(
            caplog,
            logging.ERROR,
            '2022-01-19|2022-09-30',
        )

        assert len(error_messages) == 1

    def test_early_filing_date_is_kept_as_given(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        # pins the current behaviour: the provider doesn't detect a filing dated before the end of its period yet
        result = provider.get_data_block_data(
            main_identifier=EARLY_FILING_DATES.symbol,
            data_block=FundamentalsDataBlock,
            configuration=ANNUAL_CONFIGURATION,
        )
        expected_period_end_date = datetime.date(2011, 1, 31)

        assert result.rows['2010-11-23'].period_end_date == expected_period_end_date

    def test_empty_filing_date_returns_no_rows(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=EMPTY_FILING_DATE.symbol,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )

        assert result.rows == {}

    def test_empty_filing_date_is_logged_as_error(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            provider.get_data_block_data(
                main_identifier=EMPTY_FILING_DATE.symbol,
                data_block=FundamentalsDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )
        error_messages = find_logged_messages(
            caplog,
            logging.ERROR,
            "can't be processed",
        )

        assert len(error_messages) == 1

    def test_empty_income_statements_return_no_rows(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=EMPTY_INCOME_STATEMENTS.symbol,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )

        assert result.rows == {}

    def test_empty_income_statements_are_logged_as_error(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            provider.get_data_block_data(
                main_identifier=EMPTY_INCOME_STATEMENTS.symbol,
                data_block=FundamentalsDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )
        error_messages = find_logged_messages(
            caplog,
            logging.ERROR,
            'without an income statement',
        )

        assert len(error_messages) == 1

    def test_frequency_change_keeps_only_latest_frequency_rows(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=FREQUENCY_CHANGE.symbol,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        expected_row_keys = [
            '2025-12-31',
            '2026-06-30',
        ]

        assert list(result.rows) == expected_row_keys

    def test_frequency_change_is_logged_as_error(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            provider.get_data_block_data(
                main_identifier=FREQUENCY_CHANGE.symbol,
                data_block=FundamentalsDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )
        error_messages = find_logged_messages(
            caplog,
            logging.ERROR,
            'changed its reporting frequency',
        )

        assert len(error_messages) == 1

    def test_half_yearly_reports_are_kept(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=HALF_YEARLY_REPORTS.symbol,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        expected_row_count = 10

        assert len(result.rows) == expected_row_count

    def test_half_yearly_reports_are_logged_as_warning(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            provider.get_data_block_data(
                main_identifier=HALF_YEARLY_REPORTS.symbol,
                data_block=FundamentalsDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )
        warning_messages = find_logged_messages(
            caplog,
            logging.WARNING,
            'span 6 months each',
        )

        assert len(warning_messages) == 1

    def test_income_statement_and_cash_flow_statement_keep_their_own_net_income(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        # both statements of the filing have a net income, with different amounts
        result = provider.get_data_block_data(
            main_identifier=FREQUENCY_CHANGE.symbol,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        row = result.rows['2025-12-31']
        net_incomes = {
            'cash_flow': row.cash_flow.net_income,
            'income_statement': row.income_statement.net_income,
        }
        expected = {
            'cash_flow': decimal.Decimal('2136570'),
            'income_statement': decimal.Decimal('2137130'),
        }

        assert net_incomes == expected

    def test_irregular_annual_filing_is_omitted(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=IRREGULAR_FILINGS.symbol,
            data_block=FundamentalsDataBlock,
            configuration=ANNUAL_CONFIGURATION,
        )
        expected_row_keys = [
            '2018-06-30',
            '2019-12-19',
        ]

        assert list(result.rows) == expected_row_keys

    def test_irregular_quarterly_filings_are_omitted(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=IRREGULAR_FILINGS.symbol,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        period_end_dates = [
            fundamental_row.period_end_date
            for fundamental_row in result.rows.values()
        ]
        omitted_period_end_dates = {
            datetime.date(2017, 6, 30),
            datetime.date(2018, 9, 30),
            datetime.date(2018, 12, 31),
            datetime.date(2019, 3, 31),
        }

        assert omitted_period_end_dates.isdisjoint(period_end_dates)

    def test_irregular_filings_are_logged_as_warning(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            provider.get_data_block_data(
                main_identifier=IRREGULAR_FILINGS.symbol,
                data_block=FundamentalsDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )
        warning_messages = find_logged_messages(
            caplog,
            logging.WARNING,
            'irregular',
        )

        assert len(warning_messages) == 1

    def test_late_income_statement_row_follows_the_later_period_emptied_one(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=LATE_INCOME_STATEMENT.symbol,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        period_end_dates = {
            filing_date: (
                fundamental_row.period_end_date.isoformat(),
                fundamental_row.income_statement is None,
            )
            for (filing_date, fundamental_row) in result.rows.items()
            if '1998-02-01' < filing_date < '1998-07-01'
        }
        expected = {
            '1998-02-17': (
                '1997-12-31',
                True,
            ),
            '1998-05-15': (
                '1998-03-31',
                True,
            ),
            '1998-06-03': (
                '1997-12-31',
                False,
            ),
        }

        assert period_end_dates == expected

    def test_mismatched_filing_dates_keep_income_statement_rows(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        # the balance sheets filed before their income statement empty the row until it's filed, while the ones filed
        # after it would only empty the row that already has it
        result = provider.get_data_block_data(
            main_identifier=MISMATCHED_FILING_DATES.symbol,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        emptied_rows = {
            filing_date: fundamental_row.income_statement is None
            for (filing_date, fundamental_row) in result.rows.items()
        }
        expected = {
            '2022-08-04': True,
            '2022-08-09': False,
            '2022-11-02': False,
            '2023-02-17': False,
            '2023-05-04': True,
            '2023-05-05': False,
            '2023-08-02': False,
        }

        assert emptied_rows == expected

    def test_mismatched_period_end_filings_are_emptied(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=MISMATCHED_PERIOD_ENDS.symbol,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        emptied_row_keys = [
            filing_date
            for (filing_date, fundamental_row) in result.rows.items()
            if fundamental_row.income_statement is None
        ]
        expected = [
            '2011-05-13',
            '2011-08-12',
            '2011-11-14',
            '2012-02-29',
        ]

        assert emptied_row_keys == expected

    def test_mismatched_period_end_rows_keep_the_matching_values(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=MISMATCHED_PERIOD_ENDS.symbol,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        fundamental_row = result.rows['2011-05-13']

        assert (
            fundamental_row.accepted_date.date(),
            fundamental_row.fiscal_period,
            fundamental_row.fiscal_year,
            fundamental_row.period_end_date,
        ) == (
            datetime.date(2011, 5, 13),
            'Q1',
            2011,
            None,
        )

    def test_mismatched_period_end_filings_are_logged_as_single_error(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        # each filing has one row for each of its period ends, which aren't irregular filings, nor missing statements
        with caplog.at_level(logging.WARNING):
            provider.get_data_block_data(
                main_identifier=MISMATCHED_PERIOD_ENDS.symbol,
                data_block=FundamentalsDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )
        log_records = [
            (
                log_record.levelno,
                '2011-05-13|2011-03-31' in log_record.getMessage(),
                '2011-05-13|2011-04-03' in log_record.getMessage(),
            )
            for log_record in caplog.records
        ]
        expected = [
            (
                logging.ERROR,
                True,
                True,
            ),
        ]

        assert log_records == expected

    def test_missing_cash_flow_statement_rows_are_kept(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=MISSING_CASH_FLOW_STATEMENTS.symbol,
            data_block=FundamentalsDataBlock,
            configuration=ANNUAL_CONFIGURATION,
        )
        expected_row_keys = [
            '1985-12-31',
            '1986-12-31',
            '1987-12-31',
            '1988-12-31',
            '1989-12-31',
            '1990-12-31',
        ]

        assert list(result.rows) == expected_row_keys

    def test_missing_cash_flow_statement_is_none(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        # the income statement also has a net income and a depreciation, which don't belong to the cash flow statement
        result = provider.get_data_block_data(
            main_identifier=MISSING_CASH_FLOW_STATEMENTS.symbol,
            data_block=FundamentalsDataBlock,
            configuration=ANNUAL_CONFIGURATION,
        )

        assert result.rows['1986-12-31'].cash_flow is None

    def test_missing_fiscal_period_row_only_keeps_its_filing_date(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        # a row needs a fiscal period to keep the rest of its values
        result = provider.get_data_block_data(
            main_identifier=MISSING_FISCAL_PERIOD.symbol,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )

        assert result.rows['2024-01-30'] is None

    def test_missing_income_statement_row_keeps_its_period(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=MISSING_INCOME_STATEMENT.symbol,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )

        assert result.rows['2024-01-30'].period_end_date == datetime.date(2023, 12, 31)

    def test_missing_income_statement_filing_is_emptied(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=MISSING_INCOME_STATEMENT.symbol,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        emptied_rows = {
            filing_date: fundamental_row.income_statement is None
            for (filing_date, fundamental_row) in result.rows.items()
        }
        expected = {
            '2023-04-25': False,
            '2023-07-27': False,
            '2023-10-24': False,
            '2024-01-30': True,
        }

        assert emptied_rows == expected

    def test_missing_income_statement_is_logged_as_error(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            provider.get_data_block_data(
                main_identifier=MISSING_INCOME_STATEMENT.symbol,
                data_block=FundamentalsDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )
        error_messages = find_logged_messages(
            caplog,
            logging.ERROR,
            '2024-01-30|2023-12-31',
        )

        assert len(error_messages) == 1

    def test_new_company_null_annual_filing_dates_are_logged_as_error(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            provider.get_data_block_data(
                main_identifier=NEW_COMPANY_NULL_FILING_DATES.symbol,
                data_block=FundamentalsDataBlock,
                configuration=ANNUAL_CONFIGURATION,
            )
        error_messages = find_logged_messages(
            caplog,
            logging.ERROR,
            '2023-12-31|2023|FY',
        )

        assert len(error_messages) == 1

    def test_new_company_null_annual_filing_dates_return_no_rows(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=NEW_COMPANY_NULL_FILING_DATES.symbol,
            data_block=FundamentalsDataBlock,
            configuration=ANNUAL_CONFIGURATION,
        )

        assert result.rows == {}

    def test_new_company_null_quarterly_filing_date_is_logged_as_error(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            provider.get_data_block_data(
                main_identifier=NEW_COMPANY_NULL_FILING_DATES.symbol,
                data_block=FundamentalsDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )
        error_messages = find_logged_messages(
            caplog,
            logging.ERROR,
            '2025-06-30|2025|Q2',
        )

        assert len(error_messages) == 1

    def test_new_company_null_quarterly_filing_date_returns_no_rows(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=NEW_COMPANY_NULL_FILING_DATES.symbol,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )

        assert result.rows == {}

    def test_null_filing_date_is_logged_as_error_identifying_its_statements(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            provider.get_data_block_data(
                main_identifier=NULL_FILING_DATE.symbol,
                data_block=FundamentalsDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )
        error_messages = find_logged_messages(
            caplog,
            logging.ERROR,
            'without a filing date',
        )
        expected_error_message = "\n".join([
            f"{NULL_FILING_DATE.symbol} fundamental data endpoints returned statements without a filing date,",
            "omitting its fundamental data. Statements without a filing date, per endpoint:",
            "https://financialmodelingprep.com/stable/cash-flow-statement:",
            "----------------------",
            "date|fiscalYear|period",
            "2018-09-30|2019|Q2",
            "----------------------",
            "https://financialmodelingprep.com/stable/income-statement:",
            "----------------------",
            "date|fiscalYear|period",
            "2018-09-30|2019|Q2",
            "----------------------",
        ])

        assert error_messages == [expected_error_message]

    def test_null_filing_date_returns_no_rows(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=NULL_FILING_DATE.symbol,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )

        assert result.rows == {}

    def test_null_optional_statement_filing_dates_are_logged_as_single_error(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            provider.get_data_block_data(
                main_identifier=NULL_OPTIONAL_STATEMENT_FILING_DATES.symbol,
                data_block=FundamentalsDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )
        logged_messages = [
            (log_record.levelno, log_record.getMessage())
            for log_record in caplog.records
        ]
        expected_error_message = "\n".join([
            " ".join([
                f"{NULL_OPTIONAL_STATEMENT_FILING_DATES.symbol} fundamental data endpoints returned balance sheet or",
                "cash flow statements without a filing date.",
            ]),
            "Omitting the following statements, per endpoint:",
            "https://financialmodelingprep.com/stable/balance-sheet-statement:",
            "----------------------",
            "date|fiscalYear|period",
            "2023-12-31|2024|Q2",
            "2023-09-30|2024|Q1",
            "2023-06-30|2023|Q4",
            "2023-03-31|2023|Q3",
            "----------------------",
            "https://financialmodelingprep.com/stable/cash-flow-statement:",
            "----------------------",
            "date|fiscalYear|period",
            "2023-12-31|2024|Q2",
            "----------------------",
        ])

        assert logged_messages == [
            (logging.ERROR, expected_error_message),
        ]

    def test_null_optional_statement_filing_dates_only_omit_their_statements(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=NULL_OPTIONAL_STATEMENT_FILING_DATES.symbol,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        omitted_statements = {
            filing_date: [
                statement_name
                for statement_name in ('balance_sheet', 'cash_flow', 'income_statement')
                if getattr(fundamental_row, statement_name) is None
            ]
            for (filing_date, fundamental_row) in result.rows.items()
        }
        expected = {
            '2023-04-25': ['balance_sheet'],
            '2023-07-27': ['balance_sheet'],
            '2023-10-24': ['balance_sheet'],
            '2024-01-30': ['balance_sheet', 'cash_flow'],
        }

        assert omitted_statements == expected

    def test_placeholder_filing_dates_are_kept_as_given(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        # pins the current behaviour: the provider doesn't detect a filing date that's only the end of its period yet
        result = provider.get_data_block_data(
            main_identifier=PLACEHOLDER_FILING_DATES.symbol,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        row_keys_not_at_period_end = [
            filing_date
            for (filing_date, fundamental_row) in result.rows.items()
            if filing_date != fundamental_row.period_end_date.isoformat()
        ]

        assert row_keys_not_at_period_end == []

    def test_unknown_symbol_returns_no_rows(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=UNKNOWN_SYMBOL,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )

        assert result.rows == {}

    def test_unknown_symbol_is_logged_as_warning(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            provider.get_data_block_data(
                main_identifier=UNKNOWN_SYMBOL,
                data_block=FundamentalsDataBlock,
                configuration=ANNUAL_CONFIGURATION,
            )
        warning_messages = find_logged_messages(
            caplog,
            logging.WARNING,
            'returned no data',
        )

        assert len(warning_messages) == 1


class TestGetMarketData:
    def test_duplicate_dates_raise_unprocessable_data_error(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        with pytest.raises(IdentifierUnprocessableDataError):
            provider.get_data_block_data(
                main_identifier=DUPLICATE_MARKET_DATES.symbol,
                data_block=MarketDailyDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )

    def test_empty_date_raises_unprocessable_data_error(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        with pytest.raises(IdentifierUnprocessableDataError):
            provider.get_data_block_data(
                main_identifier=EMPTY_MARKET_DATE.symbol,
                data_block=MarketDailyDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )

    def test_null_date_raises_unprocessable_data_error(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        # The prices without a date used to be dropped by the merge, leaving that day's unadjusted prices null
        with pytest.raises(IdentifierUnprocessableDataError):
            provider.get_data_block_data(
                main_identifier=NULL_MARKET_DATE.symbol,
                data_block=MarketDailyDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )

    def test_null_date_error_names_its_endpoint(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        with pytest.raises(IdentifierUnprocessableDataError) as error_info:
            provider.get_data_block_data(
                main_identifier=NULL_MARKET_DATE.symbol,
                data_block=MarketDailyDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )
        expected_record_start = "\n\thttps://financialmodelingprep.com/stable/historical-price-eod/non-split-adjusted: "

        assert expected_record_start in str(error_info.value)

    def test_unknown_symbol_raises_identifier_not_found(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        with pytest.raises(IdentifierNotFoundError):
            provider.get_data_block_data(
                main_identifier=UNKNOWN_SYMBOL,
                data_block=MarketDailyDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )


class TestGetSplitData:
    def test_duplicate_split_dates_return_no_rows(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=DUPLICATE_SPLIT_DATES.symbol,
            data_block=SplitsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )

        assert result.rows == {}

    def test_duplicate_split_dates_are_logged_as_error(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            provider.get_data_block_data(
                main_identifier=DUPLICATE_SPLIT_DATES.symbol,
                data_block=SplitsDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )
        error_messages = find_logged_messages(
            caplog,
            logging.ERROR,
            'duplicate split dates',
        )

        assert len(error_messages) == 1

    def test_empty_split_date_returns_no_rows(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=EMPTY_SPLIT_DATE.symbol,
            data_block=SplitsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )

        assert result.rows == {}

    def test_empty_split_date_is_logged_as_error(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            provider.get_data_block_data(
                main_identifier=EMPTY_SPLIT_DATE.symbol,
                data_block=SplitsDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )
        error_messages = find_logged_messages(
            caplog,
            logging.ERROR,
            "can't be processed",
        )

        assert len(error_messages) == 1

    def test_unknown_symbol_returns_no_rows(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=UNKNOWN_SYMBOL,
            data_block=SplitsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )

        assert result.rows == {}

    def test_unknown_symbol_is_logged_as_warning(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            provider.get_data_block_data(
                main_identifier=UNKNOWN_SYMBOL,
                data_block=SplitsDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )
        warning_messages = find_logged_messages(
            caplog,
            logging.WARNING,
            'returned no data',
        )

        assert len(warning_messages) == 1
