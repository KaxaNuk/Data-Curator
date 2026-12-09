"""
Computations on PyArrow arrays that `pyarrow.compute` lacks, built from its functions.

Building them from PyArrow's own functions avoids iterating over the arrays' values in Python, which takes many times as
long for large arrays.
"""
import pyarrow
import pyarrow.compute


def build_range_array(value_range: range) -> pyarrow.Int64Array:
    """
    Build the int64 array of a Python range's values, like `pyarrow.array(value_range, type=pyarrow.int64())`.

    Computing the values in PyArrow avoids iterating over the range in Python, which takes over ten times as long for
    large ranges, like the positions of a large array's rows.

    Parameters
    ----------
    value_range
        The range whose values to build

    Returns
    -------
    The range's values, in the range's order
    """
    steps = pyarrow.repeat(
        pyarrow.scalar(
            value_range.step,
            type=pyarrow.int64(),
        ),
        len(value_range),
    )

    # Starting one step before the range's start makes the running sum of the steps reach the start on the first value
    return pyarrow.compute.cumulative_sum(
        steps,
        start=value_range.start - value_range.step,
    )


def count_values_before(
    *,
    cutoffs: pyarrow.Array,
    sorted_values: pyarrow.Array,
) -> pyarrow.Int64Array:
    """
    Count the values before each cutoff, which is also the position of the first value at or after it.

    Like numpy's `searchsorted` with its default left side, the values before a cutoff are the ones lower than it, like
    the timestamps earlier than a given one.

    Parameters
    ----------
    cutoffs
        The cutoffs to count the values before, with the same type as the values, in any order
    sorted_values
        The values to count, sorted from lowest to highest, like a master clock's timestamps

    Returns
    -------
    The number of values before each cutoff, or null for the null cutoffs
    """
    latest_value_rows = match_latest_rows(
        allow_exact_matches=False,
        cutoffs=cutoffs,
        values=sorted_values,
    )
    # As the values are sorted, the row of each cutoff's latest value before it is one less than their count, while
    # the cutoffs without any values before them have none to count
    value_counts = pyarrow.compute.fill_null(
        pyarrow.compute.add(
            latest_value_rows,
            1,
        ),
        0,
    )

    return pyarrow.compute.if_else(
        pyarrow.compute.is_null(cutoffs),
        pyarrow.scalar(
            None,
            type=pyarrow.int64(),
        ),
        value_counts,
    )


def expand_row_ranges(
    *,
    starts: pyarrow.Int64Array,
    stops: pyarrow.Int64Array,
) -> tuple[pyarrow.Int64Array, pyarrow.Int64Array]:
    """
    Expand each row's range, from its start up to before its stop, into one row for each of the range's values.

    Like concatenating `range(start, stop)` for each row, along with the row's position repeated for each of its
    values, but computed in PyArrow instead of iterating over the rows in Python.

    Parameters
    ----------
    starts
        The first value of each row's range, or null for the rows without a range
    stops
        The value after the last one of each row's range, or null for the rows without a range

    Returns
    -------
    The values of all the rows' ranges, in the rows' order, and the position of the row each value belongs to
    """
    # Like Python's ranges, the ranges stopping at or before their start are empty
    range_lengths = pyarrow.compute.max_element_wise(
        pyarrow.compute.fill_null(
            pyarrow.compute.subtract(
                stops,
                starts,
            ),
            0,
        ),
        0,
    )
    range_offsets = pyarrow.concat_arrays([
        pyarrow.array(
            [0],
            type=pyarrow.int64(),
        ),
        pyarrow.compute.cumulative_sum(range_lengths),
    ])
    value_count = range_offsets[-1].as_py()
    # The parent indices of the lists holding each row's range repeat each row's position for each of its values
    range_lists = pyarrow.LargeListArray.from_arrays(
        range_offsets,
        pyarrow.nulls(value_count),
    )
    value_rows = pyarrow.compute.list_parent_indices(range_lists)
    # Shifting each value's position among all the values by its row's start minus the position of its row's first
    # value gets the value itself
    row_value_shifts = pyarrow.compute.subtract(
        starts,
        range_offsets.slice(
            0,
            len(starts),
        ),
    )
    range_values = pyarrow.compute.add(
        build_range_array(
            range(value_count)
        ),
        pyarrow.compute.take(
            row_value_shifts,
            value_rows,
        ),
    )

    return (
        range_values,
        value_rows,
    )


def find_runs_without_nulls(values: pyarrow.Array) -> list[range]:
    """
    Return the positions of each run of consecutive rows without nulls or NaNs.

    Parameters
    ----------
    values
        The values whose runs to find

    Returns
    -------
    The range of positions of each run, from first to last
    """
    null_positions = pyarrow.compute.indices_nonzero(
        pyarrow.compute.is_null(
            values,
            nan_is_null=True,
        )
    ).to_pylist()
    run_starts = [
        0,
        *(
            null_position + 1
            for null_position in null_positions
        ),
    ]
    run_stops = [
        *null_positions,
        len(values),
    ]

    return [
        range(run_start, run_stop)
        for (run_start, run_stop) in zip(
            run_starts,
            run_stops,
            strict=True
        )
        if run_stop > run_start
    ]


def match_latest_rows(
    *,
    allow_exact_matches: bool,
    cutoffs: pyarrow.Array,
    values: pyarrow.Array,
) -> pyarrow.Int64Array:
    """
    Match each cutoff to the row of the latest value before it, like an as-of join.

    The latest value before a cutoff is the highest one lower than it, or lower or equal when allowing the exact
    matches, like the latest of some timestamps as of a given one. Among equal values, the last row gets matched,
    while the null values never get matched. The values and the cutoffs can be in any order, though the sorted cutoffs
    get matched faster.

    Parameters
    ----------
    allow_exact_matches
        Whether to match each cutoff to the values equal to it, like the pandas `merge_asof` option of the same name
    cutoffs
        The cutoffs to match, each to its latest value, with the same type as the values, in any order
    values
        The values whose rows the cutoffs get matched to, in any order

    Returns
    -------
    The row of the latest value before each cutoff, or null for the cutoffs without any values before them, as well as
    for the null cutoffs
    """
    value_rows = build_range_array(
        range(len(values))
    )
    cutoff_placeholder_rows = pyarrow.nulls(
        len(cutoffs),
        type=pyarrow.int64(),
    )

    # Placing the values before the cutoffs keeps them first among equal entries through the stable sort, so each cutoff
    # also matches the values equal to it, while placing them after the cutoffs keeps them from matching
    if allow_exact_matches:
        combined_entries = pyarrow.concat_arrays([
            values,
            cutoffs,
        ])
        combined_value_rows = pyarrow.concat_arrays([
            value_rows,
            cutoff_placeholder_rows,
        ])
    else:
        combined_entries = pyarrow.concat_arrays([
            cutoffs,
            values,
        ])
        combined_value_rows = pyarrow.concat_arrays([
            cutoff_placeholder_rows,
            value_rows,
        ])

    sorted_positions = pyarrow.compute.sort_indices(combined_entries)
    sorted_value_rows = pyarrow.compute.take(
        combined_value_rows,
        sorted_positions,
    )
    # The cutoffs are the sorted entries without a value row, and each one gets the latest value sorted before it,
    # while the null values get sorted at the end, after all the cutoffs except the null ones
    is_sorted_cutoff = pyarrow.compute.is_null(sorted_value_rows)
    latest_value_rows = pyarrow.compute.fill_null_forward(sorted_value_rows)
    sorted_cutoff_latest_value_rows = pyarrow.compute.filter(
        latest_value_rows,
        is_sorted_cutoff,
    )

    # The stable sort keeps the sorted cutoffs in their own order
    if _is_sorted_without_nulls(cutoffs):
        return sorted_cutoff_latest_value_rows

    # Sorting the cutoffs' sorted positions inverts the sort, getting back the cutoffs in their own order
    sorted_cutoff_positions = pyarrow.compute.filter(
        sorted_positions,
        is_sorted_cutoff,
    )
    cutoff_latest_value_rows = pyarrow.compute.take(
        sorted_cutoff_latest_value_rows,
        pyarrow.compute.sort_indices(sorted_cutoff_positions),
    )

    # The null cutoffs get sorted at the end, so they need their match removed
    return pyarrow.compute.if_else(
        pyarrow.compute.is_null(cutoffs),
        pyarrow.scalar(
            None,
            type=pyarrow.int64(),
        ),
        cutoff_latest_value_rows,
    )


def replace_zeros_with_null(values: pyarrow.Array) -> pyarrow.Array:
    """
    Replace an array's zero values with nulls, like for the divisors of a PyArrow division, which gives inf or NaN.

    Parameters
    ----------
    values
        The values to replace in

    Returns
    -------
    The values, with null instead of each zero
    """
    return pyarrow.compute.if_else(
        pyarrow.compute.equal(
            values,
            0,
        ),
        pyarrow.scalar(
            None,
            type=values.type,
        ),
        values,
    )


def _is_sorted_without_nulls(values: pyarrow.Array) -> bool:
    """
    Return whether the values are sorted from lowest to highest, without any nulls or NaNs.

    Parameters
    ----------
    values
        The values to check

    Returns
    -------
    Whether each value is lower than or equal to the next one
    """
    if values.null_count > 0:
        return False

    # The NaNs aren't lower than or equal to any value, so they make the values unsorted
    is_sorted_pair = pyarrow.compute.less_equal(
        values.slice(
            0,
            max(len(values) - 1, 0),
        ),
        values.slice(1),
    )

    return pyarrow.compute.all(
        is_sorted_pair,
        min_count=0,
    ).as_py()
