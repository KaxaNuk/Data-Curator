import dataclasses
import datetime

import pyarrow

from kaxanuk.data_curator.data_blocks.fundamentals import FundamentalsDataBlock
from .fixtures import (
    irregular_filings,
    rows,
)


class TestFindConsolidatedTableIrregularFilingRows:
    def test_emptied_row_before_the_usable_one_of_its_period(self):
        table = pyarrow.table({
            'FundamentalDataRow.filing_date': [
                datetime.date(2021, 2, 12),
                datetime.date(2021, 4, 27),
                datetime.date(2021, 5, 10),
            ],
            'FundamentalDataRow.period_end_date': [
                datetime.date(2020, 12, 31),
                datetime.date(2021, 3, 31),
                datetime.date(2021, 3, 31),
            ],
        })
        emptied_rows_mask = pyarrow.array([
            False,
            True,
            False,
        ])
        result = FundamentalsDataBlock.find_consolidated_table_irregular_filing_rows(
            table,
            emptied_rows_mask=emptied_rows_mask,
        )

        assert result is None

    def test_emptied_row_after_the_usable_one_of_its_period(self):
        table = pyarrow.table({
            'FundamentalDataRow.filing_date': [
                datetime.date(2022, 8, 9),
                datetime.date(2022, 11, 2),
                datetime.date(2022, 11, 3),
            ],
            'FundamentalDataRow.period_end_date': [
                datetime.date(2022, 6, 30),
                datetime.date(2022, 9, 30),
                datetime.date(2022, 9, 30),
            ],
        })
        emptied_rows_mask = pyarrow.array([
            False,
            False,
            True,
        ])
        result = FundamentalsDataBlock.find_consolidated_table_irregular_filing_rows(
            table,
            emptied_rows_mask=emptied_rows_mask,
        )
        expected = pyarrow.array([
            False,
            False,
            True,
        ])

        assert result.equals(expected)

    def test_emptied_row_filed_with_a_usable_one(self):
        # only one of the rows with the same filing date can be kept, even if the emptied one has a later period
        table = pyarrow.table({
            'FundamentalDataRow.filing_date': [
                datetime.date(2022, 8, 9),
                datetime.date(2022, 8, 9),
            ],
            'FundamentalDataRow.period_end_date': [
                datetime.date(2022, 3, 31),
                datetime.date(2022, 6, 30),
            ],
        })
        emptied_rows_mask = pyarrow.array([
            False,
            True,
        ])
        result = FundamentalsDataBlock.find_consolidated_table_irregular_filing_rows(
            table,
            emptied_rows_mask=emptied_rows_mask,
        )
        expected = pyarrow.array([
            False,
            True,
        ])

        assert result.equals(expected)

    def test_usable_amendment(self):
        table = pyarrow.table({
            'FundamentalDataRow.filing_date': [
                datetime.date(2022, 8, 9),
                datetime.date(2022, 11, 2),
                datetime.date(2022, 12, 1),
            ],
            'FundamentalDataRow.period_end_date': [
                datetime.date(2022, 6, 30),
                datetime.date(2022, 9, 30),
                datetime.date(2022, 6, 30),
            ],
        })
        emptied_rows_mask = pyarrow.array([
            True,
            False,
            False,
        ])
        result = FundamentalsDataBlock.find_consolidated_table_irregular_filing_rows(
            table,
            emptied_rows_mask=emptied_rows_mask,
        )
        expected = pyarrow.array([
            False,
            False,
            True,
        ])

        assert result.equals(expected)

    def test_every_row_emptied(self):
        table = pyarrow.table({
            'FundamentalDataRow.filing_date': [
                datetime.date(2022, 8, 9),
                datetime.date(2022, 11, 2),
            ],
            'FundamentalDataRow.period_end_date': [
                datetime.date(2022, 6, 30),
                datetime.date(2022, 9, 30),
            ],
        })
        emptied_rows_mask = pyarrow.array([
            True,
            True,
        ])
        result = FundamentalsDataBlock.find_consolidated_table_irregular_filing_rows(
            table,
            emptied_rows_mask=emptied_rows_mask,
        )

        assert result is None


class TestFindConsolidatedTableMismatchedPeriodEndRows:
    def test_filing_with_several_period_ends_for_the_same_fiscal_period(self):
        table = pyarrow.table({
            'FundamentalDataRow.filing_date': [
                datetime.date(2024, 5, 10),
                datetime.date(2024, 5, 10),
                datetime.date(2024, 8, 9),
            ],
            'FundamentalDataRow.period_end_date': [
                datetime.date(2024, 3, 29),
                datetime.date(2024, 3, 31),
                datetime.date(2024, 6, 30),
            ],
            'FundamentalDataRow.fiscal_year': [
                2024,
                2024,
                2024,
            ],
            'FundamentalDataRow.fiscal_period': [
                'Q1',
                'Q1',
                'Q2',
            ],
        })
        result = FundamentalsDataBlock.find_consolidated_table_mismatched_period_end_rows(table)
        expected = pyarrow.array([
            True,
            True,
            False,
        ])

        assert result.equals(expected)

    def test_rows_with_unknown_fiscal_periods_filed_on_the_same_day(self):
        # nothing tells whether they're for the same fiscal period
        table = pyarrow.table({
            'FundamentalDataRow.filing_date': [
                datetime.date(2024, 8, 9),
                datetime.date(2024, 8, 9),
            ],
            'FundamentalDataRow.period_end_date': [
                datetime.date(2024, 3, 31),
                datetime.date(2024, 6, 30),
            ],
            'FundamentalDataRow.fiscal_year': [
                2024,
                2024,
            ],
            'FundamentalDataRow.fiscal_period': pyarrow.array(
                [
                    None,
                    None,
                ],
                type=pyarrow.string(),
            ),
        })
        result = FundamentalsDataBlock.find_consolidated_table_mismatched_period_end_rows(table)

        assert result is None

    def test_several_fiscal_periods_filed_on_the_same_day(self):
        table = pyarrow.table({
            'FundamentalDataRow.filing_date': [
                datetime.date(2024, 8, 9),
                datetime.date(2024, 8, 9),
            ],
            'FundamentalDataRow.period_end_date': [
                datetime.date(2024, 3, 31),
                datetime.date(2024, 6, 30),
            ],
            'FundamentalDataRow.fiscal_year': [
                2024,
                2024,
            ],
            'FundamentalDataRow.fiscal_period': [
                'Q1',
                'Q2',
            ],
        })
        result = FundamentalsDataBlock.find_consolidated_table_mismatched_period_end_rows(table)

        assert result is None

    def test_single_row_per_filing(self):
        table = pyarrow.table({
            'FundamentalDataRow.filing_date': [
                datetime.date(2024, 5, 10),
                datetime.date(2024, 8, 9),
            ],
            'FundamentalDataRow.period_end_date': [
                datetime.date(2024, 3, 31),
                datetime.date(2024, 6, 30),
            ],
            'FundamentalDataRow.fiscal_year': [
                2024,
                2024,
            ],
            'FundamentalDataRow.fiscal_period': [
                'Q1',
                'Q2',
            ],
        })
        result = FundamentalsDataBlock.find_consolidated_table_mismatched_period_end_rows(table)

        assert result is None


class TestFindConsolidatedTableMissingIncomeStatementRows:
    def test_only_a_filing_with_every_income_statement_value_empty_is_found(self):
        # CMFV's filings of 2000-01-21, 1999-10-05 and 2001-03-30 from Sharadar: complete, empty, and partial
        table = pyarrow.table({
            'FundamentalDataRowBalanceSheet.assets': [
                3535510,
                3918885,
                699923,
            ],
            'FundamentalDataRowIncomeStatement.revenues': [
                62000,
                None,
                70478,
            ],
            'FundamentalDataRowIncomeStatement.net_income': [
                -568593,
                None,
                None,
            ],
        })
        result = FundamentalsDataBlock.find_consolidated_table_missing_income_statement_rows(table)
        expected = pyarrow.array([
            False,
            True,
            False,
        ])

        assert result.equals(expected)

    def test_complete_income_statements(self):
        table = pyarrow.table({
            'FundamentalDataRowIncomeStatement.revenues': [
                62000,
                70478,
            ],
        })
        result = FundamentalsDataBlock.find_consolidated_table_missing_income_statement_rows(table)

        assert result is None

    def test_table_without_income_statements(self):
        # like when the income statements endpoint returns no records
        table = pyarrow.table({
            'FundamentalDataRowBalanceSheet.assets': [
                3535510,
                3918885,
            ],
        })
        result = FundamentalsDataBlock.find_consolidated_table_missing_income_statement_rows(table)
        expected = pyarrow.array([
            True,
            True,
        ])

        assert result.equals(expected)


class TestFindConsolidatedTableRowSpanMonths:
    def test_quarterly_rows(self):
        table = pyarrow.table({
            'FundamentalDataRow.period_end_date': [
                datetime.date(2024, 3, 31),
                datetime.date(2024, 6, 30),
                datetime.date(2024, 9, 30),
            ],
        })
        result = FundamentalsDataBlock.find_consolidated_table_row_span_months(table)
        expected = 3

        assert result == expected

    def test_half_yearly_rows(self):
        table = pyarrow.table({
            'FundamentalDataRow.period_end_date': [
                datetime.date(2023, 12, 31),
                datetime.date(2024, 6, 30),
                datetime.date(2024, 12, 31),
            ],
        })
        result = FundamentalsDataBlock.find_consolidated_table_row_span_months(table)
        expected = 6

        assert result == expected

    def test_half_yearly_rows_in_descending_order(self):
        table = pyarrow.table({
            'FundamentalDataRow.period_end_date': [
                datetime.date(2024, 12, 31),
                datetime.date(2024, 6, 30),
                datetime.date(2023, 12, 31),
            ],
        })
        result = FundamentalsDataBlock.find_consolidated_table_row_span_months(table)
        expected = 6

        assert result == expected

    def test_single_row(self):
        table = pyarrow.table({
            'FundamentalDataRow.period_end_date': [
                datetime.date(2024, 6, 30),
            ],
        })
        result = FundamentalsDataBlock.find_consolidated_table_row_span_months(table)

        assert result is None


class TestFindConsolidatedTableSupersededFrequencyRows:
    def test_single_reporting_frequency(self):
        table = pyarrow.table({
            'FundamentalDataRow.period_end_date': [
                datetime.date(2024, 3, 31),
                datetime.date(2024, 6, 30),
                datetime.date(2024, 9, 30),
                datetime.date(2024, 12, 31),
            ],
        })
        result = FundamentalsDataBlock.find_consolidated_table_superseded_frequency_rows(table)

        assert result is None

    def test_half_yearly_reporting_changed_to_quarterly(self):
        table = pyarrow.table({
            'FundamentalDataRow.period_end_date': [
                datetime.date(2022, 6, 30),
                datetime.date(2022, 12, 31),
                datetime.date(2023, 6, 30),
                datetime.date(2023, 9, 30),
                datetime.date(2023, 12, 31),
            ],
        })
        result = FundamentalsDataBlock.find_consolidated_table_superseded_frequency_rows(table)
        expected = pyarrow.array([
            True,
            True,
            True,
            False,
            False,
        ])

        assert result.equals(expected)

    def test_rows_in_descending_order(self):
        table = pyarrow.table({
            'FundamentalDataRow.period_end_date': [
                datetime.date(2023, 12, 31),
                datetime.date(2023, 9, 30),
                datetime.date(2023, 6, 30),
                datetime.date(2022, 12, 31),
                datetime.date(2022, 6, 30),
            ],
        })
        result = FundamentalsDataBlock.find_consolidated_table_superseded_frequency_rows(table)
        expected = pyarrow.array([
            False,
            False,
            True,
            True,
            True,
        ])

        assert result.equals(expected)


class TestIsEmptiedRow:
    def test_row_with_income_statement(self) -> None:
        assert FundamentalsDataBlock.is_emptied_row(rows.FUNDAMENTAL_DATA_ROW) is False

    def test_row_without_data(self) -> None:
        assert FundamentalsDataBlock.is_emptied_row(None) is True

    def test_row_without_income_statement(self) -> None:
        row = dataclasses.replace(
            rows.FUNDAMENTAL_DATA_ROW,
            income_statement=None,
        )

        assert FundamentalsDataBlock.is_emptied_row(row) is True


class TestPrivateFindIrregularFilingRows:
    def test_irregular_filings(self):
        table = irregular_filings.IRREGULAR_FILINGS_TABLE
        result = FundamentalsDataBlock._find_irregular_filing_rows(
            consolidated_table=table,
            filing_date_column_name='filing_date',
            period_end_date_column_name='period_end_date',
        )
        expected = irregular_filings.IRREGULAR_FILINGS_MASK

        assert result.equals(expected)

    def test_irregular_filings_with_none(self):
        table = irregular_filings.IRREGULAR_FILINGS_WITH_NONE_TABLE
        result = FundamentalsDataBlock._find_irregular_filing_rows(
            consolidated_table=table,
            filing_date_column_name='filing_date',
            period_end_date_column_name='period_end_date',
        )
        expected = irregular_filings.IRREGULAR_FILINGS_WITH_NONE_MASK

        assert result.equals(expected)


class TestPrivateCalculateArrayPosteriorDuplicatesMask:
    def test_with_duplicates(self):
        dates_with_dupes = pyarrow.array([
            datetime.date(2023, 1, 1),
            datetime.date(2023, 1, 2),
            datetime.date(2023, 1, 1),  # duplicate
            datetime.date(2023, 1, 3),
            datetime.date(2023, 1, 2),  # duplicate
        ])
        result = FundamentalsDataBlock._calculate_array_posterior_duplicates_mask(dates_with_dupes)
        expected = pyarrow.array([False, False, True, False, True])

        assert result.equals(expected)

    def test_no_duplicates(self):
        dates_no_dupes = pyarrow.array([
            datetime.date(2023, 1, 1),
            datetime.date(2023, 1, 2),
            datetime.date(2023, 1, 3),
        ])
        result = FundamentalsDataBlock._calculate_array_posterior_duplicates_mask(dates_no_dupes)
        expected = pyarrow.array([False, False, False])

        assert result.equals(expected)


class TestPrivateCalculateRowSpansMonths:
    def test_quarterly_dates(self):
        result = FundamentalsDataBlock._calculate_row_spans_months([
            datetime.date(2024, 3, 31),
            datetime.date(2024, 6, 30),
            datetime.date(2024, 9, 30),
        ])
        expected = [None, 3, 3]

        assert result == expected

    def test_half_yearly_dates(self):
        result = FundamentalsDataBlock._calculate_row_spans_months([
            datetime.date(2023, 12, 31),
            datetime.date(2024, 6, 30),
            datetime.date(2024, 12, 31),
        ])
        expected = [None, 6, 6]

        assert result == expected

    def test_dates_deviating_within_tolerance(self):
        # half-yearly gaps of 5 and 7 months, from period end dates on 31 January
        result = FundamentalsDataBlock._calculate_row_spans_months([
            datetime.date(2007, 1, 31),
            datetime.date(2007, 6, 30),
            datetime.date(2008, 1, 31),
        ])
        expected = [None, 6, 6]

        assert result == expected

    def test_gap_matching_neither_span(self):
        result = FundamentalsDataBlock._calculate_row_spans_months([
            datetime.date(2023, 12, 31),
            datetime.date(2024, 9, 30),
        ])
        expected = [None, None]

        assert result == expected

    def test_none_date(self):
        result = FundamentalsDataBlock._calculate_row_spans_months([
            datetime.date(2024, 3, 31),
            datetime.date(2024, 6, 30),
            None,
        ])
        expected = [None, 3, None]

        assert result == expected

    def test_no_dates(self):
        result = FundamentalsDataBlock._calculate_row_spans_months([])
        expected = []

        assert result == expected


class TestPrivateFindLatestFrequencyStart:
    def test_single_reporting_frequency(self):
        result = FundamentalsDataBlock._find_latest_frequency_start([None, 3, 3, 3])
        expected = 0

        assert result == expected

    def test_missing_quarter(self):
        result = FundamentalsDataBlock._find_latest_frequency_start([None, 3, 6, 3])
        expected = 0

        assert result == expected

    def test_quarterly_after_half_yearly(self):
        result = FundamentalsDataBlock._find_latest_frequency_start([None, 6, 6, 3, 3])
        expected = 3

        assert result == expected

    def test_half_yearly_after_quarterly(self):
        result = FundamentalsDataBlock._find_latest_frequency_start([None, 3, 3, 6, 6])
        expected = 3

        assert result == expected

    def test_no_measured_spans(self):
        result = FundamentalsDataBlock._find_latest_frequency_start([None])
        expected = 0

        assert result == expected


class TestPrivateFindLatestRowSpanMonths:
    def test_quarterly_spans(self):
        result = FundamentalsDataBlock._find_latest_row_span_months([None, 3, 3])
        expected = 3

        assert result == expected

    def test_half_yearly_spans(self):
        result = FundamentalsDataBlock._find_latest_row_span_months([None, 6, 6])
        expected = 6

        assert result == expected

    def test_single_half_yearly_span(self):
        result = FundamentalsDataBlock._find_latest_row_span_months([None, 6])
        expected = 6

        assert result == expected

    def test_missing_latest_quarter(self):
        result = FundamentalsDataBlock._find_latest_row_span_months([None, 3, 3, 6])
        expected = 3

        assert result == expected

    def test_half_yearly_after_quarterly(self):
        result = FundamentalsDataBlock._find_latest_row_span_months([None, 3, 3, 6, 6])
        expected = 6

        assert result == expected

    def test_unmeasured_span_between_half_yearly_ones(self):
        result = FundamentalsDataBlock._find_latest_row_span_months([None, 6, None, 6])
        expected = 6

        assert result == expected

    def test_no_measured_spans(self):
        result = FundamentalsDataBlock._find_latest_row_span_months([None, None])

        assert result is None
