import datetime
import decimal

import pyarrow
import pytest

from kaxanuk.data_curator.modules import arrow_compute


@pytest.fixture
def sorted_dates():
    return pyarrow.array([
        datetime.date(2024, 1, 30),
        datetime.date(2024, 1, 31),
        datetime.date(2024, 2, 1),
    ])


class TestBuildRangeArray:
    def test_stop_only(self):
        result = arrow_compute.build_range_array(
            range(3)
        )
        expected = pyarrow.array(
            [0, 1, 2],
            type=pyarrow.int64(),
        )

        assert result.equals(expected)

    def test_start_and_stop(self):
        result = arrow_compute.build_range_array(
            range(2, 5)
        )
        expected = pyarrow.array(
            [2, 3, 4],
            type=pyarrow.int64(),
        )

        assert result.equals(expected)

    def test_larger_step(self):
        result = arrow_compute.build_range_array(
            range(1, 8, 3)
        )
        expected = pyarrow.array(
            [1, 4, 7],
            type=pyarrow.int64(),
        )

        assert result.equals(expected)

    def test_descending_step(self):
        result = arrow_compute.build_range_array(
            range(2, -1, -1)
        )
        expected = pyarrow.array(
            [2, 1, 0],
            type=pyarrow.int64(),
        )

        assert result.equals(expected)

    def test_empty_range(self):
        result = arrow_compute.build_range_array(
            range(0)
        )
        expected = pyarrow.array(
            [],
            type=pyarrow.int64(),
        )

        assert result.equals(expected)

    def test_stop_before_start(self):
        result = arrow_compute.build_range_array(
            range(5, 2)
        )
        expected = pyarrow.array(
            [],
            type=pyarrow.int64(),
        )

        assert result.equals(expected)


class TestCountValuesBefore:
    def test_values_before_each_cutoff(self):
        result = arrow_compute.count_values_before(
            cutoffs=pyarrow.array([
                datetime.date(2024, 1, 2),
                datetime.date(2024, 1, 3),
                datetime.date(2023, 12, 31),
                None,
                datetime.date(2024, 1, 5),
            ]),
            sorted_values=pyarrow.array([
                datetime.date(2024, 1, 1),
                datetime.date(2024, 1, 2),
                datetime.date(2024, 1, 4),
            ]),
        )
        expected = pyarrow.array(
            [1, 2, 0, None, 3],
            type=pyarrow.int64(),
        )

        assert result.equals(expected)

    def test_equal_values(self):
        result = arrow_compute.count_values_before(
            cutoffs=pyarrow.array([2, 3, 4]),
            sorted_values=pyarrow.array([1, 2, 2, 3]),
        )
        expected = pyarrow.array(
            [1, 3, 4],
            type=pyarrow.int64(),
        )

        assert result.equals(expected)


class TestExpandRowRanges:
    def test_values_of_each_range(self):
        (result_values, result_rows) = arrow_compute.expand_row_ranges(
            starts=pyarrow.array(
                [3, 0, 5],
                type=pyarrow.int64(),
            ),
            stops=pyarrow.array(
                [5, 1, 8],
                type=pyarrow.int64(),
            ),
        )
        expected = {
            'values': [3, 4, 0, 5, 6, 7],
            'rows': [0, 0, 1, 2, 2, 2],
        }

        assert {'values': result_values.to_pylist(), 'rows': result_rows.to_pylist()} == expected

    def test_rows_without_ranges(self):
        # The null rows and the ones stopping at or before their start get no values, like Python's empty ranges
        (result_values, result_rows) = arrow_compute.expand_row_ranges(
            starts=pyarrow.array(
                [None, 2, 4, 1],
                type=pyarrow.int64(),
            ),
            stops=pyarrow.array(
                [None, 2, 3, 3],
                type=pyarrow.int64(),
            ),
        )
        expected = {
            'values': [1, 2],
            'rows': [3, 3],
        }

        assert {'values': result_values.to_pylist(), 'rows': result_rows.to_pylist()} == expected

    def test_int64_arrays(self):
        (result_values, result_rows) = arrow_compute.expand_row_ranges(
            starts=pyarrow.array(
                [0],
                type=pyarrow.int64(),
            ),
            stops=pyarrow.array(
                [2],
                type=pyarrow.int64(),
            ),
        )
        expected = (
            pyarrow.int64(),
            pyarrow.int64(),
        )

        assert (result_values.type, result_rows.type) == expected

    def test_no_rows(self):
        (result_values, result_rows) = arrow_compute.expand_row_ranges(
            starts=pyarrow.array(
                [],
                type=pyarrow.int64(),
            ),
            stops=pyarrow.array(
                [],
                type=pyarrow.int64(),
            ),
        )
        expected = {
            'values': [],
            'rows': [],
        }

        assert {'values': result_values.to_pylist(), 'rows': result_rows.to_pylist()} == expected


class TestFindRunsWithoutNulls:
    def test_runs_between_nulls(self):
        result = arrow_compute.find_runs_without_nulls(
            pyarrow.array([1.0, None, 2.0, float('nan'), None, 3.0, 4.0])
        )

        assert result == [range(1), range(2, 3), range(5, 7)]


class TestMatchLatestRows:
    def test_latest_value_at_or_before_each_cutoff(self):
        result = arrow_compute.match_latest_rows(
            allow_exact_matches=True,
            cutoffs=pyarrow.array([
                datetime.datetime(2024, 1, 30, 11),
                datetime.datetime(2024, 1, 30, 9, 30),
                datetime.datetime(2024, 1, 30, 10, 29),
            ]),
            values=pyarrow.array([
                datetime.datetime(2024, 1, 30, 9, 30),
                datetime.datetime(2024, 1, 30, 10, 30),
            ]),
        )
        expected = pyarrow.array(
            [1, 0, 0],
            type=pyarrow.int64(),
        )

        assert result.equals(expected)

    def test_latest_value_before_each_cutoff_without_exact_matches(self):
        result = arrow_compute.match_latest_rows(
            allow_exact_matches=False,
            cutoffs=pyarrow.array([
                datetime.datetime(2024, 1, 30, 11),
                datetime.datetime(2024, 1, 30, 9, 30),
                datetime.datetime(2024, 1, 30, 10, 30),
            ]),
            values=pyarrow.array([
                datetime.datetime(2024, 1, 30, 9, 30),
                datetime.datetime(2024, 1, 30, 10, 30),
            ]),
        )
        expected = pyarrow.array(
            [1, None, 0],
            type=pyarrow.int64(),
        )

        assert result.equals(expected)

    def test_cutoffs_before_all_values(self):
        result = arrow_compute.match_latest_rows(
            allow_exact_matches=True,
            cutoffs=pyarrow.array([
                datetime.datetime(2024, 1, 30, 9),
            ]),
            values=pyarrow.array([
                datetime.datetime(2024, 1, 30, 9, 30),
            ]),
        )
        expected = pyarrow.array(
            [None],
            type=pyarrow.int64(),
        )

        assert result.equals(expected)

    def test_null_cutoff(self):
        result = arrow_compute.match_latest_rows(
            allow_exact_matches=True,
            cutoffs=pyarrow.array(
                [None],
                type=pyarrow.timestamp('us'),
            ),
            values=pyarrow.array([
                datetime.datetime(2024, 1, 30, 9, 30),
            ]),
        )
        expected = pyarrow.array(
            [None],
            type=pyarrow.int64(),
        )

        assert result.equals(expected)

    def test_latest_value_at_or_before_each_sorted_cutoff(
        self,
        sorted_dates,
    ):
        result = arrow_compute.match_latest_rows(
            allow_exact_matches=True,
            cutoffs=sorted_dates,
            values=pyarrow.array([
                datetime.date(2024, 1, 29),
                datetime.date(2024, 1, 31),
            ]),
        )
        expected = pyarrow.array(
            [0, 1, 1],
            type=pyarrow.int64(),
        )

        assert result.equals(expected)

    def test_sorted_cutoffs_before_all_values(
        self,
        sorted_dates,
    ):
        result = arrow_compute.match_latest_rows(
            allow_exact_matches=True,
            cutoffs=sorted_dates,
            values=pyarrow.array([
                datetime.date(2024, 1, 31),
            ]),
        )
        expected = pyarrow.array(
            [None, 0, 0],
            type=pyarrow.int64(),
        )

        assert result.equals(expected)

    def test_unsorted_values(
        self,
        sorted_dates,
    ):
        result = arrow_compute.match_latest_rows(
            allow_exact_matches=True,
            cutoffs=sorted_dates,
            values=pyarrow.array([
                datetime.date(2024, 1, 31),
                datetime.date(2024, 1, 29),
            ]),
        )
        expected = pyarrow.array(
            [1, 0, 0],
            type=pyarrow.int64(),
        )

        assert result.equals(expected)

    def test_last_of_equal_values(
        self,
        sorted_dates,
    ):
        result = arrow_compute.match_latest_rows(
            allow_exact_matches=True,
            cutoffs=sorted_dates,
            values=pyarrow.array([
                datetime.date(2024, 1, 31),
                datetime.date(2024, 1, 31),
            ]),
        )
        expected = pyarrow.array(
            [None, 1, 1],
            type=pyarrow.int64(),
        )

        assert result.equals(expected)

    def test_null_value(
        self,
        sorted_dates,
    ):
        result = arrow_compute.match_latest_rows(
            allow_exact_matches=True,
            cutoffs=sorted_dates,
            values=pyarrow.array([
                None,
                datetime.date(2024, 1, 29),
            ]),
        )
        expected = pyarrow.array(
            [1, 1, 1],
            type=pyarrow.int64(),
        )

        assert result.equals(expected)

    def test_empty_values(
        self,
        sorted_dates,
    ):
        result = arrow_compute.match_latest_rows(
            allow_exact_matches=True,
            cutoffs=sorted_dates,
            values=pyarrow.array(
                [],
                type=pyarrow.date32(),
            ),
        )
        expected = pyarrow.array(
            [None, None, None],
            type=pyarrow.int64(),
        )

        assert result.equals(expected)

    def test_equal_cutoffs(self):
        result = arrow_compute.match_latest_rows(
            allow_exact_matches=True,
            cutoffs=pyarrow.array([
                datetime.date(2024, 1, 30),
                datetime.date(2024, 1, 30),
                datetime.date(2024, 1, 31),
            ]),
            values=pyarrow.array([
                datetime.date(2024, 1, 30),
            ]),
        )
        expected = pyarrow.array(
            [0, 0, 0],
            type=pyarrow.int64(),
        )

        assert result.equals(expected)


class TestReplaceZerosWithNull:
    def test_float_zeros(self):
        result = arrow_compute.replace_zeros_with_null(
            pyarrow.array([2.5, 0.0, None, 1.0])
        )
        expected = pyarrow.array([2.5, None, None, 1.0])

        assert result.equals(expected)

    def test_decimal_zeros(self):
        result = arrow_compute.replace_zeros_with_null(
            pyarrow.array([
                decimal.Decimal('1.50'),
                decimal.Decimal('0.00'),
            ])
        )
        expected = pyarrow.array([
            decimal.Decimal('1.50'),
            None,
        ])

        assert result.equals(expected)


class TestPrivateIsSortedWithoutNulls:
    def test_sorted_values(self):
        result = arrow_compute._is_sorted_without_nulls(
            pyarrow.array([1, 2, 2, 5])
        )

        assert result is True

    def test_unsorted_values(self):
        result = arrow_compute._is_sorted_without_nulls(
            pyarrow.array([1, 3, 2])
        )

        assert result is False

    def test_null_value(self):
        result = arrow_compute._is_sorted_without_nulls(
            pyarrow.array([1, None, 2])
        )

        assert result is False

    def test_nan_value(self):
        result = arrow_compute._is_sorted_without_nulls(
            pyarrow.array([1.0, float('nan')])
        )

        assert result is False

    def test_no_values(self):
        result = arrow_compute._is_sorted_without_nulls(
            pyarrow.array(
                [],
                type=pyarrow.int64(),
            )
        )

        assert result is True
