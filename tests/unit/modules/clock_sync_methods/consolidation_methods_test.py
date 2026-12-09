import decimal

import pyarrow
import pytest

from kaxanuk.data_curator import clock_sync_methods


@pytest.fixture
def master_row_indices():
    # Rows 0 to 3 belong to master row 0, row 4 to master row 2, and row 5 to none of them
    return pyarrow.array(
        [0, 0, 0, 0, 2, None],
        type=pyarrow.int64(),
    )


@pytest.fixture
def reference_array():
    return pyarrow.array([None, 5, 2, None, 3, 7])


class TestFirst:
    def test_first_valid_row_of_each_master_row(
        self,
        master_row_indices,
        reference_array,
    ):
        result = clock_sync_methods.ConsolidationMethods.first(
            reference_array,
            master_row_indices,
            3,
        )
        expected = pyarrow.array([5, None, 3])

        assert result.equals(expected)

    def test_interleaved_master_rows(self):
        result = clock_sync_methods.ConsolidationMethods.first(
            pyarrow.array([1, 2, 3, 4]),
            pyarrow.array(
                [0, 1, 0, 1],
                type=pyarrow.int64(),
            ),
            2,
        )
        expected = pyarrow.array([1, 2])

        assert result.equals(expected)

    def test_decimal_values(self):
        # PyArrow's grouped first and last aggregations lack decimal kernels, so the rows get selected by position
        result = clock_sync_methods.ConsolidationMethods.first(
            pyarrow.array([decimal.Decimal('1.5'), decimal.Decimal('5.5'), None, decimal.Decimal('2.5')]),
            pyarrow.array(
                [0, 0, 0, 1],
                type=pyarrow.int64(),
            ),
            2,
        )
        expected = pyarrow.array([decimal.Decimal('1.5'), decimal.Decimal('2.5')])

        assert result.equals(expected)

    def test_null_array(
        self,
        master_row_indices,
    ):
        result = clock_sync_methods.ConsolidationMethods.first(
            pyarrow.nulls(6),
            master_row_indices,
            3,
        )
        expected = pyarrow.nulls(3)

        assert result.equals(expected)


class TestInfillLast:
    def test_master_rows_without_reference_rows(self):
        result = clock_sync_methods.ConsolidationMethods.infill_last(
            pyarrow.array([1, 2, 3]),
            pyarrow.array(
                [0, 0, 2],
                type=pyarrow.int64(),
            ),
            4,
        )
        expected = pyarrow.array([2, 2, 3, 3])

        assert result.equals(expected)

    def test_interleaved_master_rows(self):
        result = clock_sync_methods.ConsolidationMethods.infill_last(
            pyarrow.array([1, 2, 3, 4]),
            pyarrow.array(
                [0, 1, 0, 1],
                type=pyarrow.int64(),
            ),
            3,
        )
        expected = pyarrow.array([3, 4, 4])

        assert result.equals(expected)

    def test_newer_null_replaces_older_value(self):
        result = clock_sync_methods.ConsolidationMethods.infill_last(
            pyarrow.array([1, None]),
            pyarrow.array(
                [0, 1],
                type=pyarrow.int64(),
            ),
            3,
        )
        expected = pyarrow.array(
            [1, None, None],
            type=pyarrow.int64(),
        )

        assert result.equals(expected)

    def test_reference_rows_before_master_clock(self):
        result = clock_sync_methods.ConsolidationMethods.infill_last(
            pyarrow.array([1, 2, 3]),
            pyarrow.array(
                [-1, -1, 1],
                type=pyarrow.int64(),
            ),
            3,
        )
        # The last row before the master clock holds the state of master row 0, until master row 1 changes it
        expected = pyarrow.array([2, 3, 3])

        assert result.equals(expected)

    def test_master_rows_before_all_reference_rows(self):
        result = clock_sync_methods.ConsolidationMethods.infill_last(
            pyarrow.array([5]),
            pyarrow.array(
                [1],
                type=pyarrow.int64(),
            ),
            3,
        )
        expected = pyarrow.array([None, 5, 5])

        assert result.equals(expected)

    def test_reference_rows_after_master_clock(self):
        result = clock_sync_methods.ConsolidationMethods.infill_last(
            pyarrow.array([1, 2]),
            pyarrow.array(
                [0, None],
                type=pyarrow.int64(),
            ),
            2,
        )
        expected = pyarrow.array([1, 1])

        assert result.equals(expected)

    def test_decimal_values(self):
        # The newer null replaces the older value before the master clock, until master row 1 changes it
        result = clock_sync_methods.ConsolidationMethods.infill_last(
            pyarrow.array([decimal.Decimal('1.5'), decimal.Decimal('5.5'), None, decimal.Decimal('2.5')]),
            pyarrow.array(
                [-1, -1, -1, 1],
                type=pyarrow.int64(),
            ),
            3,
        )
        expected = pyarrow.array([None, decimal.Decimal('2.5'), decimal.Decimal('2.5')])

        assert result.equals(expected)

    def test_null_array(
        self,
        master_row_indices,
    ):
        result = clock_sync_methods.ConsolidationMethods.infill_last(
            pyarrow.nulls(6),
            master_row_indices,
            3,
        )
        expected = pyarrow.nulls(3)

        assert result.equals(expected)

    def test_empty_reference_array(self):
        result = clock_sync_methods.ConsolidationMethods.infill_last(
            pyarrow.array(
                [],
                type=pyarrow.int64(),
            ),
            pyarrow.array(
                [],
                type=pyarrow.int64(),
            ),
            2,
        )
        expected = pyarrow.array(
            [None, None],
            type=pyarrow.int64(),
        )

        assert result.equals(expected)


class TestLast:
    def test_last_valid_row_of_each_master_row(
        self,
        master_row_indices,
        reference_array,
    ):
        result = clock_sync_methods.ConsolidationMethods.last(
            reference_array,
            master_row_indices,
            3,
        )
        expected = pyarrow.array([2, None, 3])

        assert result.equals(expected)

    def test_interleaved_master_rows(self):
        result = clock_sync_methods.ConsolidationMethods.last(
            pyarrow.array([1, 2, 3, 4]),
            pyarrow.array(
                [0, 1, 0, 1],
                type=pyarrow.int64(),
            ),
            2,
        )
        expected = pyarrow.array([3, 4])

        assert result.equals(expected)

    def test_decimal_values(self):
        # PyArrow's grouped first and last aggregations lack decimal kernels, so the rows get selected by position
        result = clock_sync_methods.ConsolidationMethods.last(
            pyarrow.array([decimal.Decimal('1.5'), decimal.Decimal('5.5'), None, decimal.Decimal('2.5')]),
            pyarrow.array(
                [0, 0, 0, 1],
                type=pyarrow.int64(),
            ),
            2,
        )
        expected = pyarrow.array([decimal.Decimal('5.5'), decimal.Decimal('2.5')])

        assert result.equals(expected)

    def test_null_array(
        self,
        master_row_indices,
    ):
        result = clock_sync_methods.ConsolidationMethods.last(
            pyarrow.nulls(6),
            master_row_indices,
            3,
        )
        expected = pyarrow.nulls(3)

        assert result.equals(expected)


class TestMax:
    def test_maximum_of_each_master_row(
        self,
        master_row_indices,
        reference_array,
    ):
        result = clock_sync_methods.ConsolidationMethods.max(
            reference_array,
            master_row_indices,
            3,
        )
        expected = pyarrow.array([5, None, 3])

        assert result.equals(expected)

    def test_null_array(
        self,
        master_row_indices,
    ):
        result = clock_sync_methods.ConsolidationMethods.max(
            pyarrow.nulls(6),
            master_row_indices,
            3,
        )
        expected = pyarrow.nulls(3)

        assert result.equals(expected)


class TestMean:
    def test_mean_of_each_master_row(
        self,
        master_row_indices,
        reference_array,
    ):
        result = clock_sync_methods.ConsolidationMethods.mean(
            reference_array,
            master_row_indices,
            3,
        )
        expected = pyarrow.array([3.5, None, 3.0])

        assert result.equals(expected)

    def test_null_array(
        self,
        master_row_indices,
    ):
        result = clock_sync_methods.ConsolidationMethods.mean(
            pyarrow.nulls(6),
            master_row_indices,
            3,
        )
        expected = pyarrow.nulls(3)

        assert result.equals(expected)


class TestMin:
    def test_minimum_of_each_master_row(
        self,
        master_row_indices,
        reference_array,
    ):
        result = clock_sync_methods.ConsolidationMethods.min(
            reference_array,
            master_row_indices,
            3,
        )
        expected = pyarrow.array([2, None, 3])

        assert result.equals(expected)

    def test_null_array(
        self,
        master_row_indices,
    ):
        result = clock_sync_methods.ConsolidationMethods.min(
            pyarrow.nulls(6),
            master_row_indices,
            3,
        )
        expected = pyarrow.nulls(3)

        assert result.equals(expected)


class TestNull:
    def test_null_of_reference_array_type_for_each_master_row(
        self,
        master_row_indices,
        reference_array,
    ):
        result = clock_sync_methods.ConsolidationMethods.null(
            reference_array,
            master_row_indices,
            3,
        )
        expected = pyarrow.nulls(
            3,
            type=pyarrow.int64(),
        )

        assert result.equals(expected)

    def test_null_array(
        self,
        master_row_indices,
    ):
        result = clock_sync_methods.ConsolidationMethods.null(
            pyarrow.nulls(6),
            master_row_indices,
            3,
        )
        expected = pyarrow.nulls(3)

        assert result.equals(expected)


class TestProduct:
    def test_product_of_each_master_row(
        self,
        master_row_indices,
        reference_array,
    ):
        result = clock_sync_methods.ConsolidationMethods.product(
            reference_array,
            master_row_indices,
            3,
        )
        expected = pyarrow.array([10, None, 3])

        assert result.equals(expected)

    def test_float_ratios(self):
        # A 2:1 split followed by a 3:1 split in the same period amounts to a 6:1 split
        result = clock_sync_methods.ConsolidationMethods.product(
            pyarrow.array([2.0, 3.0]),
            pyarrow.array(
                [0, 0],
                type=pyarrow.int64(),
            ),
            1,
        )
        expected = pyarrow.array([6.0])

        assert result.equals(expected)

    def test_null_array(
        self,
        master_row_indices,
    ):
        result = clock_sync_methods.ConsolidationMethods.product(
            pyarrow.nulls(6),
            master_row_indices,
            3,
        )
        expected = pyarrow.nulls(3)

        assert result.equals(expected)


class TestSum:
    def test_sum_of_each_master_row(
        self,
        master_row_indices,
        reference_array,
    ):
        result = clock_sync_methods.ConsolidationMethods.sum(
            reference_array,
            master_row_indices,
            3,
        )
        expected = pyarrow.array([7, None, 3])

        assert result.equals(expected)

    def test_null_array(
        self,
        master_row_indices,
    ):
        result = clock_sync_methods.ConsolidationMethods.sum(
            pyarrow.nulls(6),
            master_row_indices,
            3,
        )
        expected = pyarrow.nulls(3)

        assert result.equals(expected)


class TestPrivateAggregate:
    @pytest.mark.parametrize(
        (
            'aggregation',
            'expected_list',
        ),
        [
            ('first', [5, None, 3]),
            ('last', [2, None, 3]),
            ('max', [5, None, 3]),
            ('mean', [3.5, None, 3.0]),
            ('min', [2, None, 3]),
            ('product', [10, None, 3]),
            ('sum', [7, None, 3]),
        ]
    )
    def test_aggregation(
        self,
        master_row_indices,
        reference_array,
        aggregation,
        expected_list,
    ):
        result = clock_sync_methods.ConsolidationMethods._aggregate(
            aggregation=aggregation,
            master_row_count=3,
            master_row_indices=master_row_indices,
            reference_array=reference_array,
        )
        expected = pyarrow.array(expected_list)

        assert result.equals(expected)

    @pytest.mark.parametrize(
        (
            'aggregation',
            'expected_list',
        ),
        [
            ('first', [1, 2]),
            ('last', [3, 4]),
        ]
    )
    def test_ordered_aggregation_with_interleaved_master_rows(
        self,
        aggregation,
        expected_list,
    ):
        result = clock_sync_methods.ConsolidationMethods._aggregate(
            aggregation=aggregation,
            master_row_count=2,
            master_row_indices=pyarrow.array(
                [0, 1, 0, 1],
                type=pyarrow.int64(),
            ),
            reference_array=pyarrow.array([1, 2, 3, 4]),
        )
        expected = pyarrow.array(expected_list)

        assert result.equals(expected)

    def test_null_array(
        self,
        master_row_indices,
    ):
        result = clock_sync_methods.ConsolidationMethods._aggregate(
            aggregation='sum',
            master_row_count=3,
            master_row_indices=master_row_indices,
            reference_array=pyarrow.nulls(6),
        )
        expected = pyarrow.nulls(3)

        assert result.equals(expected)

    def test_reference_rows_outside_all_master_rows(self):
        result = clock_sync_methods.ConsolidationMethods._aggregate(
            aggregation='sum',
            master_row_count=2,
            master_row_indices=pyarrow.array(
                [None, None],
                type=pyarrow.int64(),
            ),
            reference_array=pyarrow.array([1, 2]),
        )
        expected = pyarrow.array(
            [None, None],
            type=pyarrow.int64(),
        )

        assert result.equals(expected)

    def test_reference_rows_before_master_clock(self):
        result = clock_sync_methods.ConsolidationMethods._aggregate(
            aggregation='sum',
            master_row_count=2,
            master_row_indices=pyarrow.array(
                [-1, 0],
                type=pyarrow.int64(),
            ),
            reference_array=pyarrow.array([1, 2]),
        )
        expected = pyarrow.array(
            [2, None],
            type=pyarrow.int64(),
        )

        assert result.equals(expected)

    def test_empty_reference_array(self):
        result = clock_sync_methods.ConsolidationMethods._aggregate(
            aggregation='sum',
            master_row_count=2,
            master_row_indices=pyarrow.array(
                [],
                type=pyarrow.int64(),
            ),
            reference_array=pyarrow.array(
                [],
                type=pyarrow.int64(),
            ),
        )
        expected = pyarrow.array(
            [None, None],
            type=pyarrow.int64(),
        )

        assert result.equals(expected)


class TestPrivateCalculateSelectedRowPositions:
    def test_first_valid_rows(
        self,
        master_row_indices,
        reference_array,
    ):
        result = clock_sync_methods.ConsolidationMethods._calculate_selected_row_positions(
            master_row_indices=master_row_indices,
            position_aggregation='min',
            reference_array=reference_array,
            skip_nulls=True,
        )
        expected = {
            'master_row': [0, 2],
            'position': [1, 4],
        }

        assert result.sort_by('master_row').to_pydict() == expected

    def test_last_valid_rows(
        self,
        master_row_indices,
        reference_array,
    ):
        result = clock_sync_methods.ConsolidationMethods._calculate_selected_row_positions(
            master_row_indices=master_row_indices,
            position_aggregation='max',
            reference_array=reference_array,
            skip_nulls=True,
        )
        expected = {
            'master_row': [0, 2],
            'position': [2, 4],
        }

        assert result.sort_by('master_row').to_pydict() == expected

    def test_last_rows_keeping_nulls(
        self,
        master_row_indices,
        reference_array,
    ):
        result = clock_sync_methods.ConsolidationMethods._calculate_selected_row_positions(
            master_row_indices=master_row_indices,
            position_aggregation='max',
            reference_array=reference_array,
            skip_nulls=False,
        )
        expected = {
            'master_row': [0, 2],
            'position': [3, 4],
        }

        assert result.sort_by('master_row').to_pydict() == expected

    def test_reference_rows_before_master_clock(self):
        result = clock_sync_methods.ConsolidationMethods._calculate_selected_row_positions(
            master_row_indices=pyarrow.array(
                [-1, -1, 1],
                type=pyarrow.int64(),
            ),
            position_aggregation='max',
            reference_array=pyarrow.array([1, 2, 3]),
            skip_nulls=False,
        )
        expected = {
            'master_row': [-1, 1],
            'position': [1, 2],
        }

        assert result.sort_by('master_row').to_pydict() == expected

    def test_empty_reference_array(self):
        result = clock_sync_methods.ConsolidationMethods._calculate_selected_row_positions(
            master_row_indices=pyarrow.array(
                [],
                type=pyarrow.int64(),
            ),
            position_aggregation='max',
            reference_array=pyarrow.array(
                [],
                type=pyarrow.int64(),
            ),
            skip_nulls=False,
        )
        expected = {
            'master_row': [],
            'position': [],
        }

        assert result.to_pydict() == expected


class TestPrivateTakeSelectedRows:
    def test_first_valid_rows(
        self,
        master_row_indices,
        reference_array,
    ):
        result = clock_sync_methods.ConsolidationMethods._take_selected_rows(
            master_row_count=3,
            master_row_indices=master_row_indices,
            position_aggregation='min',
            reference_array=reference_array,
        )
        expected = pyarrow.array([5, None, 3])

        assert result.equals(expected)

    def test_last_valid_rows(
        self,
        master_row_indices,
        reference_array,
    ):
        result = clock_sync_methods.ConsolidationMethods._take_selected_rows(
            master_row_count=3,
            master_row_indices=master_row_indices,
            position_aggregation='max',
            reference_array=reference_array,
        )
        expected = pyarrow.array([2, None, 3])

        assert result.equals(expected)

    def test_reference_rows_before_master_clock(self):
        # The rows before the master clock keep their own group, which the master clock rows ignore
        result = clock_sync_methods.ConsolidationMethods._take_selected_rows(
            master_row_count=2,
            master_row_indices=pyarrow.array(
                [-1, 0],
                type=pyarrow.int64(),
            ),
            position_aggregation='max',
            reference_array=pyarrow.array([1, 2]),
        )
        expected = pyarrow.array([2, None])

        assert result.equals(expected)

    def test_null_array(
        self,
        master_row_indices,
    ):
        result = clock_sync_methods.ConsolidationMethods._take_selected_rows(
            master_row_count=3,
            master_row_indices=master_row_indices,
            position_aggregation='max',
            reference_array=pyarrow.nulls(6),
        )
        expected = pyarrow.nulls(3)

        assert result.equals(expected)
