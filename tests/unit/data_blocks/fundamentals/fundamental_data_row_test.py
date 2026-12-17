import dataclasses

import pytest

from kaxanuk.data_curator.exceptions import EntityValueError
from .fixtures import rows


class TestDunderPostInit:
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
