import dataclasses

import pytest

from kaxanuk.data_curator.exceptions import EntityValueError
from .fixtures import rows


class TestDunderPostInit:
    def test_negative_shares_error_names_their_value(self) -> None:
        with pytest.raises(EntityValueError) as error_info:
            dataclasses.replace(
                rows.INCOME_STATEMENT,
                weighted_average_basic_shares_outstanding=-1234567,
            )
        expected = "Negative FundamentalDataRowIncomeStatement.weighted_average_basic_shares_outstanding -1234567"

        assert str(error_info.value) == expected
