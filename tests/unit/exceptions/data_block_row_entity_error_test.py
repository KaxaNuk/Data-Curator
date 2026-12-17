import datetime

from kaxanuk.data_curator.exceptions import (
    DataBlockRowEntityError,
    EntityTypeError,
    EntityValueError,
)


class TestDunderInit:
    def test_row_at_end_of_single_line_message(self):
        error = DataBlockRowEntityError(
            entity_name='MarketDataDailyRow',
            clock_sync_field_name='date',
            clock_sync_value=datetime.date(2024, 1, 30),
            entity_error=EntityValueError("Negative MarketDataDailyRow.close -1.5"),
        )
        expected = "Negative MarketDataDailyRow.close -1.5 for the row with date 2024-01-30"

        assert str(error) == expected

    def test_row_at_end_of_summary_line_of_multiline_message(self):
        entity_message = "\n\t".join([
            "Field type errors found in MarketDataDailyRow",
            "Incorrect open type, expecting <class 'decimal.Decimal'>, got <class 'int'>: 3",
            "Incorrect close type, expecting <class 'decimal.Decimal'>, got <class 'str'>: 'x'",
        ])
        error = DataBlockRowEntityError(
            entity_name='MarketDataDailyRow',
            clock_sync_field_name='date',
            clock_sync_value=datetime.date(2024, 1, 30),
            entity_error=EntityTypeError(entity_message),
        )
        expected = "\n\t".join([
            "Field type errors found in MarketDataDailyRow for the row with date 2024-01-30",
            "Incorrect open type, expecting <class 'decimal.Decimal'>, got <class 'int'>: 3",
            "Incorrect close type, expecting <class 'decimal.Decimal'>, got <class 'str'>: 'x'",
        ])

        assert str(error) == expected
