import dataclasses
import decimal

import pytest

from kaxanuk.data_curator.exceptions import (
    EntityTypeError,
    EntityValueError,
)
from .fixtures import rows


class TestDunderPostInit:
    def test_low_above_high_error_names_their_values(self) -> None:
        with pytest.raises(EntityValueError) as error_info:
            dataclasses.replace(
                rows.MARKET_DATA_DAILY_ROW,
                high=decimal.Decimal('10.2'),
                low=decimal.Decimal('10.5'),
            )
        expected = "MarketDataDailyRow.low 10.5 > high 10.2"

        assert str(error_info.value) == expected

    def test_negative_value_error_names_its_value(self) -> None:
        with pytest.raises(EntityValueError) as error_info:
            dataclasses.replace(
                rows.MARKET_DATA_DAILY_ROW,
                close=decimal.Decimal('-1.5'),
            )
        expected = "Negative MarketDataDailyRow.close -1.5"

        assert str(error_info.value) == expected

    # noinspection PyTypeChecker
    def test_type_error_lists_fields_below_summary(self) -> None:
        with pytest.raises(EntityTypeError) as error_info:
            dataclasses.replace(
                rows.MARKET_DATA_DAILY_ROW,
                close='x',
                open=3,
            )
        expected = "\n\t".join([
            "Field type errors found in MarketDataDailyRow",
            "Incorrect open type, expecting <class 'decimal.Decimal'>, got <class 'int'>: 3",
            "Incorrect close type, expecting <class 'decimal.Decimal'>, got <class 'str'>: 'x'",
        ])

        assert str(error_info.value) == expected
