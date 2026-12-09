"""
Standard methods for syncing the clock chain columns to their master clock.

The upscale and downscale methods match the rows of a reference clock to the rows of its master clock, while the
consolidation methods consolidate the reference array rows belonging to each master clock row into a single row.
"""
import datetime

import pyarrow

from kaxanuk.data_curator.exceptions import DataColumnSyncError
from kaxanuk.data_curator.modules import arrow_compute
from kaxanuk.data_curator.modules.data_column import (
    BEFORE_MASTER_CLOCK_INDEX,
    FIXED_PERIOD_SECONDS,
    DataColumn,
    ReferencePeriods,
)


# The reference periods shorter than a day, whose periods follow the trading sessions instead of the calendar, so each
# of their rows' periods starts at the row's own timestamp and lasts its span, instead of flooring it to a calendar grid
INTRADAY_REFERENCE_PERIODS = frozenset({
    ReferencePeriods.SECOND,
    ReferencePeriods.MINUTE,
    ReferencePeriods.HOUR,
})


class ConsolidationMethods:
    """
    Methods for consolidating the reference array rows belonging to each master clock row into a single row.

    Each method except `first`, `infill_last`, `last` and `null` uses the PyArrow grouped aggregation with its same
    name, and the master clock rows without any reference array rows get null. The `first`, `infill_last` and `last`
    methods select their rows by their positions instead, as PyArrow's grouped first and last aggregations lack
    kernels for some types, like decimals. Only `infill_last` uses the reference array rows before the first master
    clock row, which the downscale methods mark with BEFORE_MASTER_CLOCK_INDEX.
    """

    @staticmethod
    def first(
        reference_array: pyarrow.Array,
        master_row_indices: pyarrow.Int64Array,
        master_row_count: int,
    ) -> pyarrow.Array:
        """
        Consolidate the reference array rows belonging to each master clock row into their first row.

        Parameters
        ----------
        reference_array
            The data at the reference clock's scale
        master_row_indices
            The index of the master clock row each reference array row belongs to
        master_row_count
            The number of master clock rows

        Returns
        -------
        The first valid reference array row belonging to each master clock row
        """
        return ConsolidationMethods._take_selected_rows(
            master_row_count=master_row_count,
            master_row_indices=master_row_indices,
            position_aggregation='min',
            reference_array=reference_array,
        )

    @staticmethod
    def infill_last(
        reference_array: pyarrow.Array,
        master_row_indices: pyarrow.Int64Array,
        master_row_count: int,
    ) -> pyarrow.Array:
        """
        Consolidate each master clock row's reference array rows into their last row, infilling the rows without any.

        For the data holding states that last until they change, like ratings, as opposed to `last`. Each master clock
        row gets the last reference array row belonging to it, or else to the latest earlier master clock row with any,
        even when that row's value is null, so a newer null replaces an older value. The reference array rows before
        the first master clock row, marked with BEFORE_MASTER_CLOCK_INDEX, hold the state of the master clock rows
        before any other reference array row.

        Parameters
        ----------
        reference_array
            The data at the reference clock's scale
        master_row_indices
            The index of the master clock row each reference array row belongs to
        master_row_count
            The number of master clock rows

        Returns
        -------
        The last reference array row belonging to each master clock row or to the latest earlier one with any, or
        null for the master clock rows before all the reference array rows
        """
        if pyarrow.types.is_null(reference_array.type):
            return pyarrow.nulls(master_row_count)

        # The rows before the master clock keep their own group, holding the state of the first master clock rows,
        # and keeping the nulls lets a newer null replace an older value
        selected_positions_table = ConsolidationMethods._calculate_selected_row_positions(
            master_row_indices=master_row_indices,
            position_aggregation='max',
            reference_array=reference_array,
            skip_nulls=False,
        )
        master_rows = arrow_compute.build_range_array(
            range(master_row_count)
        )
        latest_selected_rows = arrow_compute.match_latest_rows(
            allow_exact_matches=True,
            cutoffs=master_rows,
            values=selected_positions_table['master_row'].combine_chunks(),
        )
        latest_positions = pyarrow.compute.take(
            selected_positions_table['position'].combine_chunks(),
            latest_selected_rows,
        )

        return pyarrow.compute.take(
            reference_array,
            latest_positions,
        )

    @staticmethod
    def last(
        reference_array: pyarrow.Array,
        master_row_indices: pyarrow.Int64Array,
        master_row_count: int,
    ) -> pyarrow.Array:
        """
        Consolidate the reference array rows belonging to each master clock row into their last row.

        Parameters
        ----------
        reference_array
            The data at the reference clock's scale
        master_row_indices
            The index of the master clock row each reference array row belongs to
        master_row_count
            The number of master clock rows

        Returns
        -------
        The last valid reference array row belonging to each master clock row
        """
        return ConsolidationMethods._take_selected_rows(
            master_row_count=master_row_count,
            master_row_indices=master_row_indices,
            position_aggregation='max',
            reference_array=reference_array,
        )

    @staticmethod
    def max(
        reference_array: pyarrow.Array,
        master_row_indices: pyarrow.Int64Array,
        master_row_count: int,
    ) -> pyarrow.Array:
        """
        Consolidate the reference array rows belonging to each master clock row into their maximum value.

        Parameters
        ----------
        reference_array
            The data at the reference clock's scale
        master_row_indices
            The index of the master clock row each reference array row belongs to
        master_row_count
            The number of master clock rows

        Returns
        -------
        The maximum value of the reference array rows belonging to each master clock row
        """
        return ConsolidationMethods._aggregate(
            aggregation='max',
            master_row_count=master_row_count,
            master_row_indices=master_row_indices,
            reference_array=reference_array,
        )

    @staticmethod
    def mean(
        reference_array: pyarrow.Array,
        master_row_indices: pyarrow.Int64Array,
        master_row_count: int,
    ) -> pyarrow.Array:
        """
        Consolidate the reference array rows belonging to each master clock row into their mean value.

        Parameters
        ----------
        reference_array
            The data at the reference clock's scale
        master_row_indices
            The index of the master clock row each reference array row belongs to
        master_row_count
            The number of master clock rows

        Returns
        -------
        The mean value of the reference array rows belonging to each master clock row
        """
        return ConsolidationMethods._aggregate(
            aggregation='mean',
            master_row_count=master_row_count,
            master_row_indices=master_row_indices,
            reference_array=reference_array,
        )

    @staticmethod
    def min(
        reference_array: pyarrow.Array,
        master_row_indices: pyarrow.Int64Array,
        master_row_count: int,
    ) -> pyarrow.Array:
        """
        Consolidate the reference array rows belonging to each master clock row into their minimum value.

        Parameters
        ----------
        reference_array
            The data at the reference clock's scale
        master_row_indices
            The index of the master clock row each reference array row belongs to
        master_row_count
            The number of master clock rows

        Returns
        -------
        The minimum value of the reference array rows belonging to each master clock row
        """
        return ConsolidationMethods._aggregate(
            aggregation='min',
            master_row_count=master_row_count,
            master_row_indices=master_row_indices,
            reference_array=reference_array,
        )

    @staticmethod
    def null(
        reference_array: pyarrow.Array,
        master_row_indices: pyarrow.Int64Array,
        master_row_count: int,
    ) -> pyarrow.Array:
        """
        Consolidate the reference array rows belonging to each master clock row into null.

        For the data without any meaningful consolidation, like volume-weighted average prices without their volumes.
        The nulls keep the reference array's type, so the column keeps the same type at any scale.

        Parameters
        ----------
        reference_array
            The data at the reference clock's scale
        master_row_indices
            The index of the master clock row each reference array row belongs to, unused but part of the interface
        master_row_count
            The number of master clock rows

        Returns
        -------
        A null for each master clock row, with the reference array's type
        """
        return pyarrow.nulls(
            master_row_count,
            type=reference_array.type,
        )

    @staticmethod
    def product(
        reference_array: pyarrow.Array,
        master_row_indices: pyarrow.Int64Array,
        master_row_count: int,
    ) -> pyarrow.Array:
        """
        Consolidate the reference array rows belonging to each master clock row into the product of their values.

        For the factors that compound, like the numerators and denominators of several stock splits in the same period.

        Parameters
        ----------
        reference_array
            The data at the reference clock's scale
        master_row_indices
            The index of the master clock row each reference array row belongs to
        master_row_count
            The number of master clock rows

        Returns
        -------
        The product of the values of the reference array rows belonging to each master clock row
        """
        return ConsolidationMethods._aggregate(
            aggregation='product',
            master_row_count=master_row_count,
            master_row_indices=master_row_indices,
            reference_array=reference_array,
        )

    @staticmethod
    def sum(
        reference_array: pyarrow.Array,
        master_row_indices: pyarrow.Int64Array,
        master_row_count: int,
    ) -> pyarrow.Array:
        """
        Consolidate the reference array rows belonging to each master clock row into the sum of their values.

        Parameters
        ----------
        reference_array
            The data at the reference clock's scale
        master_row_indices
            The index of the master clock row each reference array row belongs to
        master_row_count
            The number of master clock rows

        Returns
        -------
        The sum of the values of the reference array rows belonging to each master clock row
        """
        return ConsolidationMethods._aggregate(
            aggregation='sum',
            master_row_count=master_row_count,
            master_row_indices=master_row_indices,
            reference_array=reference_array,
        )

    @staticmethod
    def _aggregate(
        *,
        aggregation: str,
        master_row_count: int,
        master_row_indices: pyarrow.Int64Array,
        reference_array: pyarrow.Array,
    ) -> pyarrow.Array:
        """
        Consolidate the reference array rows belonging to each master clock row with a PyArrow grouped aggregation.

        Parameters
        ----------
        aggregation
            The name of the PyArrow grouped aggregation
        master_row_count
            The number of master clock rows
        master_row_indices
            The index of the master clock row each reference array row belongs to
        reference_array
            The data at the reference clock's scale

        Returns
        -------
        The aggregated value of the reference array rows belonging to each master clock row, or null for the master
        clock rows without any
        """
        if pyarrow.types.is_null(reference_array.type):
            return pyarrow.nulls(master_row_count)

        rows_table = pyarrow.Table.from_arrays(
            [
                master_row_indices,
                reference_array,
            ],
            names=[
                'master_row',
                'value',
            ],
        )
        # The reference array rows outside all the master clock rows don't belong to any of them, while the ones before
        # the master clock get their own group, which the master clock rows ignore
        assigned_rows_table = rows_table.filter(
            pyarrow.compute.is_valid(
                rows_table['master_row']
            )
        )
        # The ordered aggregations, like first and last, require disabling threads
        consolidated_table = assigned_rows_table.group_by(
            'master_row',
            use_threads=False,
        ).aggregate([
            (
                'value',
                aggregation,
            ),
        ])
        master_rows = arrow_compute.build_range_array(
            range(master_row_count)
        )
        consolidated_rows = pyarrow.compute.index_in(
            master_rows,
            value_set=consolidated_table['master_row'],
        )
        consolidated_values = pyarrow.compute.take(
            consolidated_table[f'value_{aggregation}'],
            consolidated_rows,
        )

        return consolidated_values.combine_chunks()

    @staticmethod
    def _calculate_selected_row_positions(
        *,
        master_row_indices: pyarrow.Int64Array,
        position_aggregation: str,
        reference_array: pyarrow.Array,
        skip_nulls: bool,
    ) -> pyarrow.Table:
        """
        Return the position of the first or last reference array row belonging to each master clock row with any.

        Aggregating the rows' positions instead of their values works for any value type, unlike PyArrow's grouped first
        and last aggregations, which lack kernels for some types, like decimals.

        Parameters
        ----------
        master_row_indices
            The index of the master clock row each reference array row belongs to
        position_aggregation
            The PyArrow grouped aggregation of the positions: 'min' for selecting the first row, or 'max' for the last
        reference_array
            The data at the reference clock's scale
        skip_nulls
            Whether to skip the reference array rows with null values

        Returns
        -------
        The 'master_row' index of each master clock row with any rows, and the 'position' of its selected reference
        array row. The rows before the master clock keep their own group, under BEFORE_MASTER_CLOCK_INDEX.
        """
        positions = arrow_compute.build_range_array(
            range(len(reference_array))
        )
        rows_table = pyarrow.Table.from_arrays(
            [
                master_row_indices,
                positions,
            ],
            names=[
                'master_row',
                'position',
            ],
        )
        # The reference array rows outside all the master clock rows don't belong to any of them
        assigned_rows_mask = pyarrow.compute.is_valid(master_row_indices)
        if skip_nulls:
            selectable_rows_mask = pyarrow.compute.and_(
                assigned_rows_mask,
                pyarrow.compute.is_valid(reference_array),
            )
        else:
            selectable_rows_mask = assigned_rows_mask

        selectable_rows_table = rows_table.filter(selectable_rows_mask)
        # Threads only slow down grouping the arrays of a single column
        aggregated_positions_table = selectable_rows_table.group_by(
            'master_row',
            use_threads=False,
        ).aggregate([
            (
                'position',
                position_aggregation,
            ),
        ])

        return pyarrow.Table.from_arrays(
            [
                aggregated_positions_table['master_row'],
                aggregated_positions_table[f'position_{position_aggregation}'],
            ],
            names=[
                'master_row',
                'position',
            ],
        )

    @staticmethod
    def _take_selected_rows(
        *,
        master_row_count: int,
        master_row_indices: pyarrow.Int64Array,
        position_aggregation: str,
        reference_array: pyarrow.Array,
    ) -> pyarrow.Array:
        """
        Consolidate the reference array rows belonging to each master clock row into their first or last valid row.

        Parameters
        ----------
        master_row_count
            The number of master clock rows
        master_row_indices
            The index of the master clock row each reference array row belongs to
        position_aggregation
            The PyArrow grouped aggregation of the positions: 'min' for selecting the first row, or 'max' for the last
        reference_array
            The data at the reference clock's scale

        Returns
        -------
        The selected reference array row of each master clock row, or null for the master clock rows without any valid
        rows
        """
        if pyarrow.types.is_null(reference_array.type):
            return pyarrow.nulls(master_row_count)

        # The rows before the master clock get their own group, which the master clock rows ignore
        selected_positions_table = ConsolidationMethods._calculate_selected_row_positions(
            master_row_indices=master_row_indices,
            position_aggregation=position_aggregation,
            reference_array=reference_array,
            skip_nulls=True,
        )
        master_rows = arrow_compute.build_range_array(
            range(master_row_count)
        )
        selected_rows = pyarrow.compute.index_in(
            master_rows,
            value_set=selected_positions_table['master_row'],
        )
        selected_positions = pyarrow.compute.take(
            selected_positions_table['position'].combine_chunks(),
            selected_rows,
        )

        return pyarrow.compute.take(
            reference_array,
            selected_positions,
        )


class DownscaleMethods:
    """
    Methods for matching each reference clock row to the master clock row it belongs to.

    The periods are calculated by flooring the timestamps of both clocks to the master clock's reference period and
    periods per row, so each master clock row can be labeled with any timestamp inside its period, like its start, its
    end, or its first or last trading day. The intraday master clocks, with periods shorter than a day, follow their
    trading sessions instead, so each of their rows' periods starts at the row's own timestamp and lasts its span,
    which requires labeling them by the start of their periods, like 09:30 for a bar from 09:30 to 10:30. The reference
    clock rows before the first master clock row get BEFORE_MASTER_CLOCK_INDEX, so the consolidation methods holding
    states can start from them.
    """

    @staticmethod
    def group_by_calendar_period(
        master_clock_column: DataColumn,
        reference_clock_column: DataColumn,
    ) -> pyarrow.Int64Array:
        """
        Match each reference clock row to the master clock row whose calendar period contains it.

        The reference clock rows between the master clock periods, like weekend ticks with a master clock of trading
        days, don't belong to any master clock row, as opposed to `group_by_next_period_end`.

        Parameters
        ----------
        master_clock_column
            The master clock column
        reference_clock_column
            The reference clock column

        Returns
        -------
        The index of the master clock row each reference clock row belongs to, BEFORE_MASTER_CLOCK_INDEX for the
        reference clock rows before the first master clock row, or null for the rest of the reference clock rows
        outside all the master clock periods, as well as for the ones with null timestamps

        Raises
        ------
        DataColumnSyncError
            If several master clock rows fall in the same period, or intraday master clock rows start less than one
            period after the previous row
        """
        master_periods = _calculate_master_periods(master_clock_column)
        reference_periods = _calculate_reference_periods(
            master_clock_column=master_clock_column,
            reference_clock_column=reference_clock_column,
        )
        master_row_indices = pyarrow.compute.index_in(
            reference_periods,
            value_set=master_periods,
        )

        return _mark_rows_before_master_clock(
            master_periods=master_periods,
            master_row_indices=pyarrow.compute.cast(
                master_row_indices,
                pyarrow.int64(),
            ),
            reference_periods=reference_periods,
        )

    @staticmethod
    def group_by_next_period_end(
        master_clock_column: DataColumn,
        reference_clock_column: DataColumn,
    ) -> pyarrow.Int64Array:
        """
        Match each reference clock row to the first master clock row whose period ends after it.

        For the reference clocks whose rows take effect from the master clock row in progress, or else the next one,
        like the dates of dividends or splits, as opposed to `group_by_calendar_period`. Each reference clock row
        matches the master clock row whose period contains it, or when it falls between the master clock periods, like
        a payment date on a weekend with a master clock of trading days, the next master clock row. So with an intraday
        master clock, the rows dated without a time, which start at midnight, match the first master clock row of their
        date.

        Parameters
        ----------
        master_clock_column
            The master clock column
        reference_clock_column
            The reference clock column

        Returns
        -------
        The index of the master clock row each reference clock row belongs to, BEFORE_MASTER_CLOCK_INDEX for the
        reference clock rows before the first master clock row, or null for the ones after the last master clock row's
        period, as well as for the ones with null timestamps

        Raises
        ------
        DataColumnSyncError
            If several master clock rows fall in the same period, or intraday master clock rows start less than one
            period after the previous row
        """
        master_periods = _calculate_master_periods(master_clock_column)
        reference_periods = _calculate_reference_periods(
            master_clock_column=master_clock_column,
            reference_clock_column=reference_clock_column,
        )
        reference_row_count = len(reference_periods)

        # Placing the reference periods before the master periods keeps them first among equal periods through the
        # stable sort, so each reference period also matches the master period equal to it, while the null periods
        # get sorted at the end, after all the master periods
        combined_periods = pyarrow.concat_arrays([
            reference_periods,
            master_periods,
        ])
        combined_master_rows = pyarrow.concat_arrays([
            pyarrow.nulls(
                reference_row_count,
                type=pyarrow.int64(),
            ),
            arrow_compute.build_range_array(
                range(len(master_periods))
            ),
        ])
        sorted_positions = pyarrow.compute.sort_indices(combined_periods)
        sorted_master_rows = pyarrow.compute.take(
            combined_master_rows,
            sorted_positions,
        )

        # Each reference period gets the earliest master period sorted after it, and sorting the sorted positions
        # inverts the sort, getting back the reference periods in their own order
        next_master_rows = pyarrow.compute.fill_null_backward(sorted_master_rows)
        unsorted_positions = pyarrow.compute.sort_indices(sorted_positions)
        reference_next_master_rows = pyarrow.compute.take(
            next_master_rows,
            unsorted_positions.slice(0, reference_row_count),
        )

        return _mark_rows_before_master_clock(
            master_periods=master_periods,
            master_row_indices=reference_next_master_rows,
            reference_periods=reference_periods,
        )


class UpscaleMethods:
    """
    Methods for matching each master clock row to at most one reference clock row.
    """

    @staticmethod
    def match_same_period(
        master_clock_column: DataColumn,
        reference_clock_column: DataColumn,
    ) -> pyarrow.Int64Array:
        """
        Match each master clock row to the last reference clock row in the same master clock period.

        The periods are calculated by flooring the timestamps of both clocks to the master clock's reference period
        and periods per row, so with a daily master clock each master clock row gets matched to the reference clock
        row with the same date, while with an intraday master clock each master clock row's period starts at its own
        timestamp, as in the downscale methods. When several reference clock rows fall in the same period, the last
        one gets matched.

        Parameters
        ----------
        master_clock_column
            The master clock column
        reference_clock_column
            The reference clock column

        Returns
        -------
        The index of the matching reference clock row for each master clock row, or null for the master clock rows
        without a match

        Raises
        ------
        DataColumnSyncError
            If several master clock rows fall in the same period, or intraday master clock rows start less than one
            period after the previous row
        """
        master_periods = _calculate_master_periods(master_clock_column)
        reference_periods = _calculate_reference_periods(
            master_clock_column=master_clock_column,
            reference_clock_column=reference_clock_column,
        )

        # index_in matches the first of any duplicate reference periods, so matching against the reversed reference
        # periods gets the last one instead
        reference_row_count = len(reference_periods)
        reversed_reference_rows = arrow_compute.build_range_array(
            range(reference_row_count - 1, -1, -1)
        )
        reversed_reference_periods = pyarrow.compute.take(
            reference_periods,
            reversed_reference_rows,
        )
        reversed_matches = pyarrow.compute.index_in(
            master_periods,
            value_set=reversed_reference_periods,
        )
        last_reference_row = pyarrow.scalar(
            reference_row_count - 1,
            type=pyarrow.int64(),
        )

        return pyarrow.compute.subtract(
            last_reference_row,
            pyarrow.compute.cast(
                reversed_matches,
                pyarrow.int64(),
            ),
        )

    @staticmethod
    def infill_from_period_end(
        master_clock_column: DataColumn,
        reference_clock_column: DataColumn,
    ) -> pyarrow.Int64Array:
        """
        Match each master clock row to the latest reference clock row whose period ends at or before the master row's.

        For the reference clocks whose rows hold the data of a whole period, which is only known once the period ends,
        like daily or weekly price bars, as opposed to `infill_from_timestamp`. The end of each row's period gets
        calculated by ceiling its timestamp to its own clock's reference period and periods per row, so the rows can be
        labeled with any timestamp inside their period, like its start or its last trading day, except for the intraday
        clocks, whose rows get labeled by the start of their periods, so their periods end one span after their own
        timestamps. With a daily master clock, each row of a daily reference clock matches the master clock row of its
        same date, while each row of a weekly one only matches from the master clock rows of the following week onward.

        Each reference clock row stays matched to all the following master clock rows until the next reference clock
        row, without any limit on how long. When several reference clock rows' periods end at the same time, the last
        one gets matched. The reference clock rows don't need to be sorted, and the ones with null timestamps never get
        matched.

        Parameters
        ----------
        master_clock_column
            The master clock column
        reference_clock_column
            The reference clock column

        Returns
        -------
        The index of the matching reference clock row for each master clock row, or null for the master clock rows
        whose periods end before those of all the reference clock rows
        """
        reference_timestamps = _cast_to_master_clock_type(
            master_clock_column=master_clock_column,
            reference_clock_column=reference_clock_column,
        )
        master_period_ends = _calculate_period_ends(
            clock_column=master_clock_column,
            timestamps=master_clock_column.reference_array,
        )
        reference_period_ends = _calculate_period_ends(
            clock_column=reference_clock_column,
            timestamps=reference_timestamps,
        )

        return arrow_compute.match_latest_rows(
            allow_exact_matches=True,
            cutoffs=master_period_ends,
            values=reference_period_ends,
        )

    @staticmethod
    def infill_from_timestamp(
        master_clock_column: DataColumn,
        reference_clock_column: DataColumn,
    ) -> pyarrow.Int64Array:
        """
        Match each master clock row to the latest reference clock row at or before it.

        For the reference clocks whose rows hold data known from their timestamps onward, like financial statements
        labeled by their filing dates, as opposed to `infill_from_period_end`.

        Each reference clock row stays matched to all the following master clock rows until the next reference clock
        row, without any limit on how long. When several reference clock rows share the same timestamp, the last one
        gets matched. The reference clock rows don't need to be sorted, and the ones with null timestamps never get
        matched.

        Parameters
        ----------
        master_clock_column
            The master clock column
        reference_clock_column
            The reference clock column

        Returns
        -------
        The index of the matching reference clock row for each master clock row, or null for the master clock rows
        before all the reference clock rows
        """
        reference_timestamps = _cast_to_master_clock_type(
            master_clock_column=master_clock_column,
            reference_clock_column=reference_clock_column,
        )

        return arrow_compute.match_latest_rows(
            allow_exact_matches=True,
            cutoffs=master_clock_column.reference_array,
            values=reference_timestamps,
        )


def _calculate_master_periods(master_clock_column: DataColumn) -> pyarrow.Array:
    """
    Return the start of each master clock row's period.

    The periods get calculated by flooring each row's timestamp to the clock's reference period and periods per row,
    except for the intraday master clocks, whose periods start at their rows' own timestamps.

    Parameters
    ----------
    master_clock_column
        The master clock column

    Returns
    -------
    The start of each master clock row's period, from earliest to latest

    Raises
    ------
    DataColumnSyncError
        If several master clock rows fall in the same period, or intraday master clock rows start less than one period
        after the previous row
    """
    if master_clock_column.reference_period in INTRADAY_REFERENCE_PERIODS:
        master_periods = master_clock_column.reference_array
        is_overlapping_previous_row = pyarrow.compute.less(
            pyarrow.compute.pairwise_diff(master_periods),
            _calculate_span_duration(master_clock_column),
        )

        if pyarrow.compute.any(is_overlapping_previous_row).as_py():
            msg = " ".join([
                "DataColumn intraday master clock has rows starting less than its period of",
                f"{master_clock_column.periods_per_row} {master_clock_column.reference_period}",
                "after the previous row",
            ])

            raise DataColumnSyncError(msg)

        return master_periods

    master_periods = pyarrow.compute.floor_temporal(
        master_clock_column.reference_array,
        multiple=master_clock_column.periods_per_row,
        unit=master_clock_column.reference_period,
    )
    distinct_master_period_count = pyarrow.compute.count_distinct(master_periods).as_py()

    if distinct_master_period_count < len(master_periods):
        msg = " ".join([
            "DataColumn master clock has several rows in the same period of",
            f"{master_clock_column.periods_per_row} {master_clock_column.reference_period}",
        ])

        raise DataColumnSyncError(msg)

    return master_periods


def _calculate_period_ends(
    *,
    clock_column: DataColumn,
    timestamps: pyarrow.Array,
) -> pyarrow.Array:
    """
    Return the end of the period of each timestamp, in the clock's own periods.

    The periods end at the start of the next period after flooring each timestamp to the clock's reference period and
    periods per row, except for the intraday clocks, whose periods end one span after their rows' own timestamps.

    Parameters
    ----------
    clock_column
        The clock whose periods the timestamps belong to
    timestamps
        The clock's timestamps, or the clock's timestamps cast to its master clock's type

    Returns
    -------
    The end of each timestamp's period, or null for the null timestamps
    """
    if clock_column.reference_period in INTRADAY_REFERENCE_PERIODS:
        return pyarrow.compute.add(
            timestamps,
            _calculate_span_duration(clock_column),
        )

    # Ceiling strictly gets the start of the next period even for the timestamps already on a period start
    return pyarrow.compute.ceil_temporal(
        timestamps,
        multiple=clock_column.periods_per_row,
        unit=clock_column.reference_period,
        ceil_is_strictly_greater=True,
    )


def _calculate_reference_periods(
    *,
    master_clock_column: DataColumn,
    reference_clock_column: DataColumn,
) -> pyarrow.Array:
    """
    Return the start of the master clock period each reference clock row falls in.

    The periods get calculated by flooring each reference timestamp to the master clock's reference period and periods
    per row, except for the intraday master clocks, whose periods start at their rows' own timestamps, so each reference
    timestamp gets the start of the latest master clock row at or before it, as long as it falls within that row's
    span.

    Parameters
    ----------
    master_clock_column
        The master clock column
    reference_clock_column
        The reference clock column

    Returns
    -------
    The start of the master clock period each reference clock row falls in, or for an intraday master clock, the
    reference timestamp itself when it falls outside all the master clock periods, which then matches none of them;
    null for the rows with null timestamps
    """
    reference_timestamps = _cast_to_master_clock_type(
        master_clock_column=master_clock_column,
        reference_clock_column=reference_clock_column,
    )

    if master_clock_column.reference_period not in INTRADAY_REFERENCE_PERIODS:
        return pyarrow.compute.floor_temporal(
            reference_timestamps,
            multiple=master_clock_column.periods_per_row,
            unit=master_clock_column.reference_period,
        )

    master_period_starts = master_clock_column.reference_array
    latest_master_period_starts = pyarrow.compute.take(
        master_period_starts,
        arrow_compute.match_latest_rows(
            allow_exact_matches=True,
            cutoffs=reference_timestamps,
            values=master_period_starts,
        ),
    )
    latest_master_period_ends = pyarrow.compute.add(
        latest_master_period_starts,
        _calculate_span_duration(master_clock_column),
    )
    # The timestamps before all the master clock rows have no latest period, so they're outside all of them
    is_inside_latest_master_period = pyarrow.compute.fill_null(
        pyarrow.compute.less(
            reference_timestamps,
            latest_master_period_ends,
        ),
        fill_value=False,
    )

    return pyarrow.compute.if_else(
        is_inside_latest_master_period,
        latest_master_period_starts,
        reference_timestamps,
    )


def _calculate_span_duration(clock_column: DataColumn) -> pyarrow.Scalar:
    """
    Return the time spanned by each row of a clock with a fixed-length reference period, like an intraday clock.

    Parameters
    ----------
    clock_column
        The clock column

    Returns
    -------
    The duration spanned by each of the clock's rows

    Raises
    ------
    DataColumnSyncError
        If the column isn't a clock, or its reference period doesn't have a fixed length
    """
    periods_per_row = clock_column.periods_per_row
    reference_period = clock_column.reference_period

    if (
        periods_per_row is None
        or reference_period not in FIXED_PERIOD_SECONDS
    ):
        msg = "DataColumn clock span duration requires a clock with a fixed-length reference period"

        raise DataColumnSyncError(msg)

    return pyarrow.scalar(
        datetime.timedelta(
            seconds=periods_per_row * FIXED_PERIOD_SECONDS[reference_period],
        )
    )


def _cast_to_master_clock_type(
    *,
    master_clock_column: DataColumn,
    reference_clock_column: DataColumn,
) -> pyarrow.Array:
    """
    Return the reference clock's timestamps cast to the master clock's type, so the timestamps can be compared.

    This also turns the null arrays of reference clocks with no timestamps into null timestamps.

    Parameters
    ----------
    master_clock_column
        The master clock column
    reference_clock_column
        The reference clock column

    Returns
    -------
    The reference clock's timestamps, with the same type as the master clock's
    """
    master_type = master_clock_column.reference_array.type
    reference_timestamps = reference_clock_column.reference_array

    if reference_timestamps.type == master_type:
        return reference_timestamps

    return pyarrow.compute.cast(
        reference_timestamps,
        master_type,
    )


def _mark_rows_before_master_clock(
    *,
    master_periods: pyarrow.Array,
    master_row_indices: pyarrow.Int64Array,
    reference_periods: pyarrow.Array,
) -> pyarrow.Int64Array:
    """
    Return the master row indices of the reference clock rows, with BEFORE_MASTER_CLOCK_INDEX for the rows before it.

    Parameters
    ----------
    master_periods
        The start of each master clock row's period, from earliest to latest
    master_row_indices
        The index of the master clock row each reference clock row belongs to, or null for the rows belonging to none
    reference_periods
        The start of the master clock period each reference clock row falls in

    Returns
    -------
    The master row indices, with BEFORE_MASTER_CLOCK_INDEX for the reference clock rows whose period is before the
    first master clock row's
    """
    if len(master_periods) == 0:
        # Without any master clock rows, no reference clock row comes before them

        return master_row_indices

    # The rows with null periods stay null, as comparing them gives null
    is_before_master_clock = pyarrow.compute.less(
        reference_periods,
        master_periods[0],
    )

    return pyarrow.compute.if_else(
        is_before_master_clock,
        pyarrow.scalar(
            BEFORE_MASTER_CLOCK_INDEX,
            type=pyarrow.int64(),
        ),
        master_row_indices,
    )
