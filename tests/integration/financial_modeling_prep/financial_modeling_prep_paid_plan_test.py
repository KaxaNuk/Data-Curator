"""
Integration tests for the Financial Modeling Prep data provider with a paid plan's API key.

These tests create the `financial_modeling_prep_mock` fixture module's provider, which is the production provider
with only its network replaced, with the paid plan's API key, so every request is answered from the paid plan
session instead of the live web service.

The happy path tests run on a company with a split and several dividends inside the configured dates, and exercise
the public surface of the provider:
    1. `validate_api_key`.
    2. `initialize`.
    3. `get_data_block_data` for each data block, checking it returns an instance of its entity with the recorded
       rows, every mapped field populated, and the values of a sample row in their right fields.
"""

import datetime
import decimal

import pytest

from kaxanuk.data_curator.data_blocks.dividends import DividendsDataBlock
from kaxanuk.data_curator.data_blocks.fundamentals import FundamentalsDataBlock
from kaxanuk.data_curator.data_blocks.market_daily import MarketDailyDataBlock
from kaxanuk.data_curator.data_blocks.splits import SplitsDataBlock
from kaxanuk.data_curator.entities import (
    Configuration,
    DividendData,
    DividendDataRow,
    FundamentalData,
    FundamentalDataRow,
    FundamentalDataRowBalanceSheet,
    FundamentalDataRowCashFlow,
    FundamentalDataRowIncomeStatement,
    MarketData,
    MarketDataDailyRow,
    SplitData,
    SplitDataRow,
)
from .fixtures import financial_modeling_prep_mock
from .fixtures.financial_modeling_prep_mock import (
    ANNUAL_CONFIGURATION,
    HAPPY_PATH_SYMBOL,
    PAID_PLAN_API_KEY,
    QUARTERLY_CONFIGURATION,
)


@pytest.fixture(scope='module')
def provider() -> financial_modeling_prep_mock.FinancialModelingPrep:
    """
    Create the mocked provider with the paid plan's API key, answered from the paid plan session.
    """
    return financial_modeling_prep_mock.FinancialModelingPrep(api_key=PAID_PLAN_API_KEY)


@pytest.fixture(scope='module')
def initialized_provider(
    provider: financial_modeling_prep_mock.FinancialModelingPrep,
) -> financial_modeling_prep_mock.FinancialModelingPrep:
    """
    Return the mocked provider after running its `initialize` setup.
    """
    provider.initialize(configuration=QUARTERLY_CONFIGURATION)

    return provider


class TestValidateApiKey:
    def test_validate_api_key_of_paid_plan(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.validate_api_key()

        assert result is True


class TestInitialize:
    def test_initialize_does_not_raise(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.initialize(configuration=QUARTERLY_CONFIGURATION)

        assert result is None


class TestGetMarketData:
    def test_get_market_data_returns_market_data_instance(
        self,
        initialized_provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = initialized_provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=MarketDailyDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )

        assert isinstance(result, MarketData)

    def test_get_market_data_returns_a_row_for_each_recorded_trading_day(
        self,
        initialized_provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = initialized_provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=MarketDailyDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        expected_row_count = 252

        assert len(result.rows) == expected_row_count

    def test_get_market_data_rows_are_in_ascending_date_order(
        self,
        initialized_provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        # the web service answers with the newest day first
        result = initialized_provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=MarketDailyDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        row_dates = list(result.rows)

        assert row_dates == sorted(row_dates)

    def test_get_market_data_every_row_incorporates_every_mapped_tag(
        self,
        initialized_provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = initialized_provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=MarketDailyDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        endpoint_field_maps = financial_modeling_prep_mock.FinancialModelingPrep.get_data_block_endpoint_tag_map()[
            MarketDailyDataBlock
        ]
        mapped_fields = [
            field
            for endpoint_fields in endpoint_field_maps.values()
            for field in endpoint_fields
        ]
        unpopulated_row_fields = [
            (row_date, field.__name__)
            for (row_date, row) in result.rows.items()
            for field in mapped_fields
            if getattr(row, field.__name__) is None
        ]

        assert unpopulated_row_fields == []

    def test_get_market_data_row_holds_each_endpoint_values_in_its_fields(
        self,
        initialized_provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        # the last day before the split, where the unadjusted prices and volumes differ from the adjusted ones, and
        # the dividend adjusted prices from the split adjusted ones
        result = initialized_provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=MarketDailyDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        expected_row = MarketDataDailyRow(
            date=datetime.date(2020, 8, 28),
            open=decimal.Decimal('795.03'),
            high=decimal.Decimal('797.75'),
            low=decimal.Decimal('786.01'),
            close=decimal.Decimal('787.46'),
            volume=24384300,
            vwap=None,
            open_split_adjusted=decimal.Decimal('198.76'),
            high_split_adjusted=decimal.Decimal('199.44'),
            low_split_adjusted=decimal.Decimal('196.5'),
            close_split_adjusted=decimal.Decimal('196.87'),
            volume_split_adjusted=97537000,
            vwap_split_adjusted=decimal.Decimal('197.8909'),
            open_dividend_and_split_adjusted=decimal.Decimal('192.48'),
            high_dividend_and_split_adjusted=decimal.Decimal('193.14'),
            low_dividend_and_split_adjusted=decimal.Decimal('190.3'),
            close_dividend_and_split_adjusted=decimal.Decimal('190.65'),
            volume_dividend_and_split_adjusted=97537000,
            vwap_dividend_and_split_adjusted=None,
        )

        assert result.rows['2020-08-28'] == expected_row


class TestGetFundamentalData:
    def test_get_fundamental_data_returns_fundamental_data_instance(
        self,
        initialized_provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = initialized_provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )

        assert isinstance(result, FundamentalData)

    def test_get_fundamental_data_annual_rows_are_keyed_by_filing_date(
        self,
        initialized_provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = initialized_provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=FundamentalsDataBlock,
            configuration=ANNUAL_CONFIGURATION,
        )
        expected_row_keys = [
            '2019-10-31',
            '2020-10-30',
            '2021-10-29',
        ]

        assert list(result.rows) == expected_row_keys

    def test_get_fundamental_data_quarterly_rows_are_keyed_by_filing_date(
        self,
        initialized_provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = initialized_provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        expected_row_keys = [
            '2019-05-01',
            '2019-07-31',
            '2019-10-31',
            '2020-01-29',
            '2020-05-01',
            '2020-07-31',
            '2020-10-30',
            '2021-01-28',
            '2021-04-29',
            '2021-07-28',
            '2021-10-29',
            '2022-01-28',
        ]

        assert list(result.rows) == expected_row_keys

    @pytest.mark.parametrize(
        'configuration',
        [
            ANNUAL_CONFIGURATION,
            QUARTERLY_CONFIGURATION,
        ],
        ids=[
            'annual',
            'quarterly',
        ],
    )
    def test_get_fundamental_data_every_mapped_tag_populated_across_rows(
        self,
        initialized_provider: financial_modeling_prep_mock.FinancialModelingPrep,
        configuration: Configuration,
    ) -> None:
        result = initialized_provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=FundamentalsDataBlock,
            configuration=configuration,
        )
        # Fundamental rows nest their fields under sub-entities, so each field's __objclass__ tells which part
        # of a row holds it, and a single filing rarely reports every line item, so a tag counts as
        # incorporated when any row carries a value for it.
        sub_entity_attribute_by_entity = {
            FundamentalDataRow: None,
            FundamentalDataRowBalanceSheet: 'balance_sheet',
            FundamentalDataRowCashFlow: 'cash_flow',
            FundamentalDataRowIncomeStatement: 'income_statement',
        }
        endpoint_field_maps = financial_modeling_prep_mock.FinancialModelingPrep.get_data_block_endpoint_tag_map()[
            FundamentalsDataBlock
        ]
        fields = [
            field
            for endpoint_fields in endpoint_field_maps.values()
            for field in endpoint_fields
        ]
        populated_tags = set()
        for row in result.rows.values():
            for field in fields:
                sub_entity_attribute = sub_entity_attribute_by_entity[field.__objclass__]
                row_part = row if sub_entity_attribute is None else getattr(row, sub_entity_attribute)
                if (
                    row_part is not None
                    and getattr(row_part, field.__name__) is not None
                ):
                    populated_tags.add(f"{field.__objclass__.__name__}.{field.__name__}")

        expected_populated_tags = {
            f"{field.__objclass__.__name__}.{field.__name__}"
            for field in fields
        }

        assert populated_tags == expected_populated_tags

    def test_get_fundamental_data_annual_row_holds_each_statement_values_in_its_fields(
        self,
        initialized_provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = initialized_provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=FundamentalsDataBlock,
            configuration=ANNUAL_CONFIGURATION,
        )
        row = result.rows['2020-10-30']
        row_values = {
            'accepted_date': row.accepted_date,
            'filing_date': row.filing_date,
            'fiscal_period': row.fiscal_period,
            'fiscal_year': row.fiscal_year,
            'period_end_date': row.period_end_date,
            'reported_currency': row.reported_currency,
            'balance_sheet.assets': row.balance_sheet.assets,
            'balance_sheet.cash_and_cash_equivalents': row.balance_sheet.cash_and_cash_equivalents,
            'balance_sheet.current_assets': row.balance_sheet.current_assets,
            'balance_sheet.liabilities': row.balance_sheet.liabilities,
            'balance_sheet.stockholder_equity': row.balance_sheet.stockholder_equity,
            'cash_flow.capital_expenditure': row.cash_flow.capital_expenditure,
            'cash_flow.free_cash_flow': row.cash_flow.free_cash_flow,
            'cash_flow.net_cash_from_operating_activities': row.cash_flow.net_cash_from_operating_activities,
            'cash_flow.net_income': row.cash_flow.net_income,
            'income_statement.basic_earnings_per_share': row.income_statement.basic_earnings_per_share,
            'income_statement.cost_of_revenue': row.income_statement.cost_of_revenue,
            'income_statement.diluted_earnings_per_share': row.income_statement.diluted_earnings_per_share,
            'income_statement.gross_profit': row.income_statement.gross_profit,
            'income_statement.net_income': row.income_statement.net_income,
            'income_statement.revenues': row.income_statement.revenues,
            'income_statement.weighted_average_basic_shares_outstanding':
                row.income_statement.weighted_average_basic_shares_outstanding,
            'income_statement.weighted_average_diluted_shares_outstanding':
                row.income_statement.weighted_average_diluted_shares_outstanding,
        }
        expected_values = {
            'accepted_date': datetime.datetime(2020, 10, 29, 18, 6, 25),
            'filing_date': datetime.date(2020, 10, 30),
            'fiscal_period': 'FY',
            'fiscal_year': 2020,
            'period_end_date': datetime.date(2020, 9, 26),
            'reported_currency': 'USD',
            'balance_sheet.assets': decimal.Decimal('4611840000'),
            'balance_sheet.cash_and_cash_equivalents': decimal.Decimal('541310000'),
            'balance_sheet.current_assets': decimal.Decimal('2046330000'),
            'balance_sheet.liabilities': decimal.Decimal('3681470000'),
            'balance_sheet.stockholder_equity': decimal.Decimal('930360000'),
            'cash_flow.capital_expenditure': decimal.Decimal('-104100000'),
            'cash_flow.free_cash_flow': decimal.Decimal('1044600000'),
            'cash_flow.net_cash_from_operating_activities': decimal.Decimal('1148700000'),
            'cash_flow.net_income': decimal.Decimal('817470000'),
            'income_statement.basic_earnings_per_share': 5.18,
            'income_statement.cost_of_revenue': decimal.Decimal('2414350000'),
            'income_statement.diluted_earnings_per_share': 5.13,
            'income_statement.gross_profit': decimal.Decimal('1494470000'),
            'income_statement.net_income': decimal.Decimal('817470000'),
            'income_statement.revenues': decimal.Decimal('3908810000'),
            'income_statement.weighted_average_basic_shares_outstanding': 157904280,
            'income_statement.weighted_average_diluted_shares_outstanding': 159506750,
        }

        assert row_values == expected_values

    def test_get_fundamental_data_quarterly_row_holds_each_statement_values_in_its_fields(
        self,
        initialized_provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = initialized_provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        row = result.rows['2021-01-28']
        row_values = {
            'accepted_date': row.accepted_date,
            'filing_date': row.filing_date,
            'fiscal_period': row.fiscal_period,
            'fiscal_year': row.fiscal_year,
            'period_end_date': row.period_end_date,
            'reported_currency': row.reported_currency,
            'balance_sheet.assets': row.balance_sheet.assets,
            'balance_sheet.cash_and_cash_equivalents': row.balance_sheet.cash_and_cash_equivalents,
            'balance_sheet.current_assets': row.balance_sheet.current_assets,
            'balance_sheet.liabilities': row.balance_sheet.liabilities,
            'balance_sheet.stockholder_equity': row.balance_sheet.stockholder_equity,
            'cash_flow.capital_expenditure': row.cash_flow.capital_expenditure,
            'cash_flow.free_cash_flow': row.cash_flow.free_cash_flow,
            'cash_flow.net_cash_from_operating_activities': row.cash_flow.net_cash_from_operating_activities,
            'cash_flow.net_income': row.cash_flow.net_income,
            'income_statement.basic_earnings_per_share': row.income_statement.basic_earnings_per_share,
            'income_statement.cost_of_revenue': row.income_statement.cost_of_revenue,
            'income_statement.diluted_earnings_per_share': row.income_statement.diluted_earnings_per_share,
            'income_statement.gross_profit': row.income_statement.gross_profit,
            'income_statement.net_income': row.income_statement.net_income,
            'income_statement.revenues': row.income_statement.revenues,
            'income_statement.weighted_average_basic_shares_outstanding':
                row.income_statement.weighted_average_basic_shares_outstanding,
            'income_statement.weighted_average_diluted_shares_outstanding':
                row.income_statement.weighted_average_diluted_shares_outstanding,
        }
        expected_values = {
            'accepted_date': datetime.datetime(2021, 1, 27, 18, 3, 6),
            'filing_date': datetime.date(2021, 1, 28),
            'fiscal_period': 'Q1',
            'fiscal_year': 2021,
            'period_end_date': datetime.date(2020, 12, 26),
            'reported_currency': 'USD',
            'balance_sheet.assets': decimal.Decimal('4845230000'),
            'balance_sheet.cash_and_cash_equivalents': decimal.Decimal('492800000'),
            'balance_sheet.current_assets': decimal.Decimal('2108940000'),
            'balance_sheet.liabilities': decimal.Decimal('3939000000'),
            'balance_sheet.stockholder_equity': decimal.Decimal('906280000'),
            'cash_flow.capital_expenditure': decimal.Decimal('-48000000'),
            'cash_flow.free_cash_flow': decimal.Decimal('482570000'),
            'cash_flow.net_cash_from_operating_activities': decimal.Decimal('530470000'),
            'cash_flow.net_income': decimal.Decimal('393510000'),
            'income_statement.basic_earnings_per_share': 2.56,
            'income_statement.cost_of_revenue': decimal.Decimal('918410000'),
            'income_statement.diluted_earnings_per_share': 2.53,
            'income_statement.gross_profit': decimal.Decimal('606630000'),
            'income_statement.net_income': decimal.Decimal('393510000'),
            'income_statement.revenues': decimal.Decimal('1525040000'),
            'income_statement.weighted_average_basic_shares_outstanding': 154109580,
            'income_statement.weighted_average_diluted_shares_outstanding': 155734560,
        }

        assert row_values == expected_values


class TestGetDividendData:
    def test_get_dividend_data_returns_dividend_data_instance(
        self,
        initialized_provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = initialized_provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=DividendsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )

        assert isinstance(result, DividendData)

    def test_get_dividend_data_rows_are_keyed_by_ex_dividend_date(
        self,
        initialized_provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = initialized_provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=DividendsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        expected_row_keys = [
            '2019-02-08',
            '2019-05-10',
            '2019-08-09',
            '2019-11-07',
            '2020-02-07',
            '2020-05-08',
            '2020-08-07',
            '2020-11-06',
            '2021-02-05',
            '2021-05-07',
            '2021-08-06',
            '2021-11-05',
        ]

        assert list(result.rows) == expected_row_keys

    def test_get_dividend_data_every_row_incorporates_every_mapped_tag(
        self,
        initialized_provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = initialized_provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=DividendsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        endpoint_field_maps = financial_modeling_prep_mock.FinancialModelingPrep.get_data_block_endpoint_tag_map()[
            DividendsDataBlock
        ]
        mapped_fields = [
            field
            for endpoint_fields in endpoint_field_maps.values()
            for field in endpoint_fields
        ]
        unpopulated_row_fields = [
            (row_date, field.__name__)
            for (row_date, row) in result.rows.items()
            for field in mapped_fields
            if getattr(row, field.__name__) is None
        ]

        assert unpopulated_row_fields == []

    def test_get_dividend_data_row_holds_each_value_in_its_field(
        self,
        initialized_provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        # the last dividend before the split, where the dividend differs from its split adjusted one
        result = initialized_provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=DividendsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        expected_row = DividendDataRow(
            declaration_date=datetime.date(2020, 7, 30),
            ex_dividend_date=datetime.date(2020, 8, 7),
            record_date=datetime.date(2020, 8, 10),
            payment_date=datetime.date(2020, 8, 13),
            dividend=decimal.Decimal('1.37'),
            dividend_split_adjusted=decimal.Decimal('0.3425'),
        )

        assert result.rows['2020-08-07'] == expected_row


class TestGetSplitData:
    def test_get_split_data_returns_split_data_instance(
        self,
        initialized_provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = initialized_provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=SplitsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )

        assert isinstance(result, SplitData)

    def test_get_split_data_rows_are_the_recorded_splits(
        self,
        initialized_provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = initialized_provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=SplitsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        expected_rows = {
            '2020-08-31': SplitDataRow(
                split_date=datetime.date(2020, 8, 31),
                numerator=4.0,
                denominator=1.0,
            ),
        }

        assert result.rows == expected_rows
