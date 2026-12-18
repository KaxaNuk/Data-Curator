import dataclasses

import pytest

from kaxanuk.data_curator.exceptions import EntityValueError
from .fixtures import rows


class TestDunderPostInit:
    def test_balance_sheet_without_income_statement_error(self) -> None:
        with pytest.raises(EntityValueError) as error_info:
            dataclasses.replace(
                rows.FUNDAMENTAL_DATA_ROW,
                balance_sheet=rows.BALANCE_SHEET,
                income_statement=None,
            )
        expected = " ".join([
            "Incorrect FundamentalDataRow.income_statement None,",
            "expecting an income statement in the rows with a balance sheet or a cash flow",
        ])

        assert str(error_info.value) == expected

    def test_cash_flow_without_income_statement_error(self) -> None:
        with pytest.raises(EntityValueError) as error_info:
            dataclasses.replace(
                rows.FUNDAMENTAL_DATA_ROW,
                cash_flow=rows.CASH_FLOW,
                income_statement=None,
            )
        expected = " ".join([
            "Incorrect FundamentalDataRow.income_statement None,",
            "expecting an income statement in the rows with a balance sheet or a cash flow",
        ])

        assert str(error_info.value) == expected

    def test_incorrect_fiscal_period_error_names_its_value(self) -> None:
        with pytest.raises(EntityValueError) as error_info:
            dataclasses.replace(
                rows.FUNDAMENTAL_DATA_ROW,
                fiscal_period='H1',
            )
        expected = "Incorrect FundamentalDataRow.fiscal_period 'H1', expecting one of: FY, Q1, Q2, Q3, Q4"

        assert str(error_info.value) == expected

    def test_incorrect_fiscal_year_error_names_its_value(self) -> None:
        with pytest.raises(EntityValueError) as error_info:
            dataclasses.replace(
                rows.FUNDAMENTAL_DATA_ROW,
                fiscal_year=23,
            )
        expected = "Incorrect FundamentalDataRow.fiscal_year 23, expecting 4 digits"

        assert str(error_info.value) == expected

    def test_incorrect_reported_currency_error_names_its_value(self) -> None:
        with pytest.raises(EntityValueError) as error_info:
            dataclasses.replace(
                rows.FUNDAMENTAL_DATA_ROW,
                reported_currency='usd',
            )
        expected = "Incorrect FundamentalDataRow.reported_currency 'usd', expecting an uppercase 3 letter code"

        assert str(error_info.value) == expected
    def test_income_statement_without_period_end_date_error(self) -> None:
        with pytest.raises(EntityValueError) as error_info:
            dataclasses.replace(
                rows.FUNDAMENTAL_DATA_ROW,
                period_end_date=None,
            )
        expected = " ".join([
            "Incorrect FundamentalDataRow.period_end_date None,",
            "expecting a date in the rows with an income statement",
        ])

        assert str(error_info.value) == expected

    def test_row_without_statements_or_period_end_date(self) -> None:
        result = dataclasses.replace(
            rows.FUNDAMENTAL_DATA_ROW,
            income_statement=None,
            period_end_date=None,
        )

        assert (
            result.fiscal_year,
            result.fiscal_period,
        ) == (
            2023,
            'Q4',
        )
