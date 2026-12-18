import datetime
import decimal
import enum
import pathlib

import pyarrow
import pytest

from kaxanuk.data_curator.data_blocks.fundamentals import FundamentalsDataBlock
from kaxanuk.data_curator.entities import FundamentalDataRow
from kaxanuk.data_curator.exceptions import (
    DataProviderMultiEndpointCommonDataDiscrepancyError,
    DataProviderMultiEndpointCommonDataOrderError,
    DataProviderMultiEndpointDuplicateKeysError,
    DataProviderMultiEndpointNullKeysError,
    DataProviderToolkitDataConversionError,
    DataProviderToolkitRuntimeError,
)
from kaxanuk.data_curator.services.data_provider_toolkit import (
    DataProviderFieldPreprocessors,
    DataProviderToolkit,
    PreprocessedFieldMapping,
)

from .fixtures import endpoint_maps
from ...fixtures import entity_tables


@pytest.fixture
def endpoints_fundamental_example():
    class Endpoints(enum.StrEnum):
        BALANCE_SHEET_STATEMENT = 'balance-sheet-statement'
        CASH_FLOW_STATEMENT = 'cash-flow-statement'
        INCOME_STATEMENT = 'income-statement'

    return Endpoints


@pytest.fixture
def null_key_endpoint_tables():
    # The income statement's second record has no filing date, the only primary key column
    return {
        entity_tables.Endpoints.CASH_FLOW_STATEMENT: pyarrow.table({
            'MiniFundamentalRow.filing_date': [
                datetime.date(2023, 1, 2),
                datetime.date(2023, 1, 3),
            ],
            'MiniFundamentalRowCashFlow.net_income': [
                3.5,
                4.5,
            ],
        }),
        entity_tables.Endpoints.INCOME_STATEMENT: pyarrow.table({
            'MiniFundamentalRow.filing_date': [
                datetime.date(2023, 1, 2),
                None,
            ],
            'MiniFundamentalRowIncomeStatement.cost_of_revenue': [
                5.5,
                6.5,
            ],
        }),
    }


def check_if_table_preserves_row_order(
    merged_table: pyarrow.Table,
    original_table: pyarrow.Table,
) -> bool:
    """
        Check if merged_table preserves the row order of original_table,
        ignoring rows that are not in the original table.

        Args:
            original_table: The original PyArrow table
            merged_table: The merged PyArrow table

        Returns:
            True if row order is preserved, False otherwise
        """
    # Get all column names for comparison
    columns = original_table.column_names

    # Track the last found index in merged table
    last_found_index = -1

    # Iterate through each row in the original table
    for i in range(original_table.num_rows):
        # Create a filter to find this row in the merged table
        # We'll compare all columns to ensure we find the exact row
        filter_mask = None

        for col_name in columns:
            original_value = original_table[col_name][i]

            # Handle null values specially
            if original_value.is_valid:
                col_comparison = pyarrow.compute.equal(merged_table[col_name], original_value)
            else:
                col_comparison = pyarrow.compute.is_null(merged_table[col_name])

            filter_mask = (
                col_comparison if filter_mask is None
                else pyarrow.compute.and_(filter_mask, col_comparison)
            )

        # Find indices where the row matches
        matching_indices = pyarrow.compute.filter(
            pyarrow.array(range(merged_table.num_rows)),
            filter_mask
        )

        if len(matching_indices) == 0:
            # Row from original table not found in merged table
            return False

        # Get the first (should be only) matching index
        current_index = matching_indices[0].as_py()

        # Check if this index comes after the previous one
        if current_index <= last_found_index:
            return False

        last_found_index = current_index

    return True


def reverse_pyarrow_array(array: pyarrow.Array):
    indices = pyarrow.array(reversed(range(len(array))))
    return array.take(indices)


class TestTestCheckIfTablePreservesRowOrder:
    def test_nondeterministic_subset1(self):
        test1 = check_if_table_preserves_row_order(
            entity_tables.COMPOUND_KEY_MERGED_TABLE,
            entity_tables.COMPOUND_KEY_NONDETERMINISTIC_SUBSET1_TABLE,
        )

        assert test1

    def test_nondeterministic_subset2(self):
        test2 = check_if_table_preserves_row_order(
            entity_tables.COMPOUND_KEY_MERGED_TABLE,
            entity_tables.COMPOUND_KEY_NONDETERMINISTIC_SUBSET2_TABLE,
        )

        assert test2


class TestTestReversePyarrowArray:
    def test_int_array(self):
        array = pyarrow.array([3, 1, 5, 7])
        expected = pyarrow.array([7, 5, 1, 3])
        result = reverse_pyarrow_array(
            array
        )

        assert result.equals(expected)


class TestConsolidateProcessedEndpointTables:
    def test_consistent_tables(self):
        result = DataProviderToolkit.consolidate_processed_endpoint_tables(
            processed_endpoint_tables=entity_tables.ENDPOINT_TABLES_CONSISTENT,
            table_merge_fields=[entity_tables.MiniFundamentalRow.filing_date]
        )
        expected = entity_tables.CONSOLIDATED_TABLE

        assert result.equals(expected)

    def test_consistent_tables_reversed(self):
        result = DataProviderToolkit.consolidate_processed_endpoint_tables(
            processed_endpoint_tables=entity_tables.ENDPOINT_TABLES_CONSISTENT_REVERSED,
            table_merge_fields=[entity_tables.MiniFundamentalRow.filing_date],
            predominant_order_descending=True
        )
        expected = entity_tables.CONSOLIDATED_TABLE_REVERSED

        assert result.equals(expected)

    def test_empty_tables(self):
        empty_endpoint_tables = {
            endpoint: table.slice(0, 0)
            for (endpoint, table) in entity_tables.ENDPOINT_TABLES_CONSISTENT.items()
        }
        result = DataProviderToolkit.consolidate_processed_endpoint_tables(
            processed_endpoint_tables=empty_endpoint_tables,
            table_merge_fields=[entity_tables.MiniFundamentalRow.filing_date],
        )
        expected = entity_tables.CONSOLIDATED_TABLE.slice(0, 0)

        assert result.equals(expected)

    def test_same_field_of_different_entities_keeps_the_values_of_each(self):
        # The net incomes differ on the first date, and each statement is missing on one of the others
        result = DataProviderToolkit.consolidate_processed_endpoint_tables(
            processed_endpoint_tables={
                entity_tables.Endpoints.CASH_FLOW_STATEMENT: pyarrow.table({
                    'MiniFundamentalRow.filing_date': [
                        datetime.date(2023, 1, 2),
                        datetime.date(2023, 1, 3),
                    ],
                    'MiniFundamentalRowCashFlow.net_income': [
                        3.5,
                        4.5,
                    ],
                }),
                entity_tables.Endpoints.INCOME_STATEMENT: pyarrow.table({
                    'MiniFundamentalRow.filing_date': [
                        datetime.date(2023, 1, 2),
                        datetime.date(2023, 1, 4),
                    ],
                    'MiniFundamentalRowIncomeStatement.net_income': [
                        5.5,
                        6.5,
                    ],
                }),
            },
            table_merge_fields=[entity_tables.MiniFundamentalRow.filing_date],
        )
        expected = pyarrow.table({
            'MiniFundamentalRow.filing_date': [
                datetime.date(2023, 1, 2),
                datetime.date(2023, 1, 3),
                datetime.date(2023, 1, 4),
            ],
            'MiniFundamentalRowCashFlow.net_income': [
                3.5,
                4.5,
                None,
            ],
            'MiniFundamentalRowIncomeStatement.net_income': [
                5.5,
                None,
                6.5,
            ],
        })

        assert result.equals(expected)

    def test_single_table(self):
        result = DataProviderToolkit.consolidate_processed_endpoint_tables(
            processed_endpoint_tables=entity_tables.ENDPOINT_TABLES_SINGLE,
            table_merge_fields=[entity_tables.MiniFundamentalRow.filing_date]
        )
        expected = entity_tables.ENDPOINT_TABLES_SINGLE[
            entity_tables.Endpoints.BALANCE_SHEET_STATEMENT
        ]

        assert result.equals(expected)

    def test_inconsistent_tables(self):
        with pytest.raises(DataProviderMultiEndpointCommonDataDiscrepancyError):
            DataProviderToolkit.consolidate_processed_endpoint_tables(
                processed_endpoint_tables=entity_tables.ENDPOINT_TABLES_INCONSISTENT,
                table_merge_fields=[entity_tables.MiniFundamentalRow.filing_date]
            )

    def test_inconsistent_tables_with_none(self):
        with pytest.raises(DataProviderMultiEndpointCommonDataDiscrepancyError):
            DataProviderToolkit.consolidate_processed_endpoint_tables(
                processed_endpoint_tables=entity_tables.ENDPOINT_TABLES_INCONSISTENT_WITH_NONE,
                table_merge_fields=[entity_tables.MiniFundamentalRow.filing_date]
            )

    def test_merge_field_inherited_by_extended_entity(self):
        # The merge field is declared by the entity that the data block's extension replaces
        result = DataProviderToolkit.consolidate_processed_endpoint_tables(
            processed_endpoint_tables=endpoint_maps.EXAMPLE_EXTENDED_ENDPOINT_TABLES_PROCESSED,
            table_merge_fields=[FundamentalDataRow.period_end_date],
            data_block=endpoint_maps.ExtendedFundamentalsDataBlock,
        )
        expected = endpoint_maps.EXAMPLE_EXTENDED_CONSOLIDATED_TABLE

        assert result.equals(expected)

    def test_record_without_key_value_fails(self, null_key_endpoint_tables):
        with pytest.raises(DataProviderMultiEndpointNullKeysError):
            DataProviderToolkit.consolidate_processed_endpoint_tables(
                processed_endpoint_tables=null_key_endpoint_tables,
                table_merge_fields=[entity_tables.MiniFundamentalRow.filing_date],
            )

    def test_record_without_key_value_error_names_its_endpoint_and_record(self, null_key_endpoint_tables):
        with pytest.raises(DataProviderMultiEndpointNullKeysError) as error_info:
            DataProviderToolkit.consolidate_processed_endpoint_tables(
                processed_endpoint_tables=null_key_endpoint_tables,
                table_merge_fields=[entity_tables.MiniFundamentalRow.filing_date],
            )
        expected = "\n\t".join([
            " ".join([
                "Endpoints returned records without a value in any of their primary key columns,",
                "MiniFundamentalRow.filing_date:",
            ]),
            " ".join([
                "/income-statement: MiniFundamentalRow.filing_date=None,",
                "MiniFundamentalRowIncomeStatement.cost_of_revenue=6.5",
            ]),
        ])

        assert str(error_info.value) == expected

    def test_empty_record_without_key_value_dropped(self, null_key_endpoint_tables):
        # An empty record pads a table where its endpoint has no record, so dropping it loses nothing
        endpoint_tables_with_empty_record = {
            **null_key_endpoint_tables,
            entity_tables.Endpoints.INCOME_STATEMENT: pyarrow.table({
                'MiniFundamentalRow.filing_date': [
                    datetime.date(2023, 1, 2),
                    None,
                ],
                'MiniFundamentalRowIncomeStatement.cost_of_revenue': [
                    5.5,
                    None,
                ],
            }),
        }
        result = DataProviderToolkit.consolidate_processed_endpoint_tables(
            processed_endpoint_tables=endpoint_tables_with_empty_record,
            table_merge_fields=[entity_tables.MiniFundamentalRow.filing_date],
        )
        expected = pyarrow.table({
            'MiniFundamentalRow.filing_date': [
                datetime.date(2023, 1, 2),
                datetime.date(2023, 1, 3),
            ],
            'MiniFundamentalRowCashFlow.net_income': [
                3.5,
                4.5,
            ],
            'MiniFundamentalRowIncomeStatement.cost_of_revenue': [
                5.5,
                None,
            ],
        })

        assert result.equals(expected)


class TestCreateEndpointTablesFromJsonMapping:
    def test_field_changing_type_between_records_fails(self):
        json_string = '[{"date": "2023-01-02", "netIncome": "100"}, {"date": "2023-01-03", "netIncome": 150}]'

        with pytest.raises(DataProviderToolkitDataConversionError):
            DataProviderToolkit.create_endpoint_tables_from_json_mapping({
                endpoint_maps.Endpoints.CASH_FLOW_STATEMENT: json_string,
            })

    def test_parsing_error_names_its_endpoint(self):
        with pytest.raises(DataProviderToolkitDataConversionError) as error_info:
            DataProviderToolkit.create_endpoint_tables_from_json_mapping({
                endpoint_maps.Endpoints.INCOME_STATEMENT: '[{"date": "2023-01-02", "netIncome": 100}]',
                endpoint_maps.Endpoints.CASH_FLOW_STATEMENT: ''.join([
                    '[{"date": "2023-01-02", "netIncome": "100"},',
                    ' {"date": "2023-01-03", "netIncome": 150}]',
                ]),
            })
        expected_start = "Failed to parse the /cash-flow-statement endpoint table: "

        assert str(error_info.value).startswith(expected_start)


class TestEmptyDiscrepantProcessedEndpointTablesValues:
    def test_discrepant_rows_only_lose_the_discrepant_columns_values(self):
        result = DataProviderToolkit.empty_discrepant_processed_endpoint_tables_values(
            discrepancy_table=pyarrow.table({
                'MiniFundamentalRow.filing_date': [
                    datetime.date(2023, 1, 3),
                ],
                'cash-flow-statement$MiniFundamentalRow.fiscal_period': [
                    'Q1',
                ],
            }),
            discrepant_column_names={'MiniFundamentalRow.fiscal_period'},
            processed_endpoint_tables={
                entity_tables.Endpoints.CASH_FLOW_STATEMENT: pyarrow.table({
                    'MiniFundamentalRow.filing_date': [
                        datetime.date(2023, 1, 2),
                        datetime.date(2023, 1, 3),
                    ],
                    'MiniFundamentalRow.fiscal_period': [
                        'Q4',
                        'Q1',
                    ],
                    'MiniFundamentalRowCashFlow.net_income': [
                        3.5,
                        4.5,
                    ],
                }),
            },
            key_column_names=['MiniFundamentalRow.filing_date'],
        )
        expected = pyarrow.table({
            'MiniFundamentalRow.filing_date': [
                datetime.date(2023, 1, 2),
                datetime.date(2023, 1, 3),
            ],
            'MiniFundamentalRow.fiscal_period': [
                'Q4',
                None,
            ],
            'MiniFundamentalRowCashFlow.net_income': [
                3.5,
                4.5,
            ],
        })

        assert result[entity_tables.Endpoints.CASH_FLOW_STATEMENT].equals(expected)

    def test_endpoint_without_records_stays_empty(self):
        result = DataProviderToolkit.empty_discrepant_processed_endpoint_tables_values(
            discrepancy_table=pyarrow.table({
                'MiniFundamentalRow.filing_date': [
                    datetime.date(2023, 1, 3),
                ],
            }),
            discrepant_column_names={'MiniFundamentalRow.fiscal_period'},
            processed_endpoint_tables={
                entity_tables.Endpoints.CASH_FLOW_STATEMENT: pyarrow.table({}),
            },
            key_column_names=['MiniFundamentalRow.filing_date'],
        )
        expected = pyarrow.table({})

        assert result[entity_tables.Endpoints.CASH_FLOW_STATEMENT].equals(expected)


class TestEmptyTableRows:
    def test_emptied_rows_only_have_the_kept_columns_values(self):
        result = DataProviderToolkit.empty_table_rows(
            pyarrow.table({
                'date': [
                    datetime.date(2023, 1, 2),
                    datetime.date(2023, 1, 3),
                ],
                'amount': [
                    decimal.Decimal('3.5'),
                    decimal.Decimal('4.5'),
                ],
                'name': [
                    'first',
                    'second',
                ],
            }),
            emptied_rows_mask=pyarrow.array([
                True,
                False,
            ]),
            kept_column_names=['date'],
        )
        expected = pyarrow.table({
            'date': [
                datetime.date(2023, 1, 2),
                datetime.date(2023, 1, 3),
            ],
            'amount': [
                None,
                decimal.Decimal('4.5'),
            ],
            'name': [
                None,
                'second',
            ],
        })

        assert result.equals(expected)


class TestFindCommonTableMissingRowsMask:
    def test_subset_missing_some_rows(self):
        common_rows_table = pyarrow.table({
            'date': pyarrow.array([
                datetime.date.fromisoformat('2021-01-01'),
                datetime.date.fromisoformat('2021-01-02'),
                datetime.date.fromisoformat('2021-01-03'),
                datetime.date.fromisoformat('2021-01-04'),
                datetime.date.fromisoformat('2021-01-05'),
                datetime.date.fromisoformat('2021-01-06'),
            ]),
            'value': pyarrow.array([10, 20, 30, None, 50, 60]),
        })
        subset_rows_table = pyarrow.table({
            'date': pyarrow.array([
                datetime.date.fromisoformat('2021-01-02'),  # from common (index 1)
                datetime.date.fromisoformat('2021-01-04'),  # from common (index 3)
                datetime.date.fromisoformat('2021-01-06'),  # from common (index 5)
                datetime.date.fromisoformat('2021-01-07'),  # not in common
            ]),
            'value': pyarrow.array([20, None, 60, 70]),
        })
        result = DataProviderToolkit.find_common_table_missing_rows_mask(
            common_rows_table=common_rows_table,
            subset_rows_table=subset_rows_table,
        )
        expected = pyarrow.array([True, False, True, False, True, False])

        assert result.equals(expected)

    def test_empty_subset(self):
        commmon_rows_table = pyarrow.table({
            'date': pyarrow.array([
                datetime.date.fromisoformat('2021-01-02'),  # from common (index 1)
                datetime.date.fromisoformat('2021-01-04'),  # from common (index 3)
                datetime.date.fromisoformat('2021-01-06'),  # from common (index 5)
                datetime.date.fromisoformat('2021-01-07'),  # not in common
            ]),
            'value': pyarrow.array([20, None, 60, 70]),
        })
        subset_rows_table = pyarrow.table({
            'date': pyarrow.array([]),
            'value': pyarrow.array([]),
        })
        result = DataProviderToolkit.find_common_table_missing_rows_mask(
            common_rows_table=commmon_rows_table,
            subset_rows_table=subset_rows_table,
        )
        expected = pyarrow.array([True, True, True, True])

        assert result.equals(expected)

    def test_empty_common(self):
        commmon_rows_table = pyarrow.table({
            'date': pyarrow.array([]),
            'value': pyarrow.array([]),
        })
        subset_rows_table = pyarrow.table({
            'date': pyarrow.array([
                datetime.date.fromisoformat('2021-01-02'),  # from common (index 1)
                datetime.date.fromisoformat('2021-01-04'),  # from common (index 3)
                datetime.date.fromisoformat('2021-01-06'),  # from common (index 5)
                datetime.date.fromisoformat('2021-01-07'),  # not in common
            ]),
            'value': pyarrow.array([20, None, 60, 70]),
        })
        result = DataProviderToolkit.find_common_table_missing_rows_mask(
            common_rows_table=commmon_rows_table,
            subset_rows_table=subset_rows_table,
        )

        assert result is None


class TestFindTableRowsByPrimaryKeyMask:
    def test_rows_matching_every_key_column(self):
        # the second row only matches the first key column
        result = DataProviderToolkit.find_table_rows_by_primary_key_mask(
            pyarrow.table({
                'filing_date': [
                    datetime.date(2023, 1, 2),
                    datetime.date(2023, 1, 3),
                    datetime.date(2023, 1, 4),
                ],
                'period_end_date': [
                    datetime.date(2022, 6, 30),
                    datetime.date(2022, 9, 30),
                    datetime.date(2022, 12, 31),
                ],
            }),
            pyarrow.table({
                'filing_date': [
                    datetime.date(2023, 1, 4),
                    datetime.date(2023, 1, 3),
                ],
                'period_end_date': [
                    datetime.date(2022, 12, 31),
                    datetime.date(2022, 10, 2),
                ],
            }),
        )
        expected = pyarrow.array([
            False,
            False,
            True,
        ])

        assert result.equals(expected)

    def test_no_keys(self):
        keys_table = pyarrow.table({
            'filing_date': [
                datetime.date(2023, 1, 2),
            ],
        })
        result = DataProviderToolkit.find_table_rows_by_primary_key_mask(
            keys_table,
            keys_table.slice(0, 0),
        )
        expected = pyarrow.array([
            False,
        ])

        assert result.equals(expected)


class TestProcessEndpointTables:
    def test_extended_entity_of_data_block(self):
        result = DataProviderToolkit.process_endpoint_tables(
            data_block=endpoint_maps.ExtendedFundamentalsDataBlock,
            endpoint_field_map=endpoint_maps.EXTENDED_ENDPOINT_FIELD_MAP_MIXED_PREPROCESSOR_TAGS,
            endpoint_tables=endpoint_maps.EXAMPLE_EXTENDED_ENDPOINT_TABLES_PER_TAG,
        )
        expected = endpoint_maps.EXAMPLE_EXTENDED_ENDPOINT_TABLES_PROCESSED

        assert result == expected

    def test_data_block_processed_again_with_another_endpoint_field_map(self):
        # Declared inside the test, so no other test can have processed tables for it before
        class FreshFundamentalsDataBlock(endpoint_maps.ExtendedFundamentalsDataBlock):
            """
            Data block that only this test processes tables for.
            """

        DataProviderToolkit.process_endpoint_tables(
            data_block=FreshFundamentalsDataBlock,
            endpoint_field_map=endpoint_maps.ENDPOINT_FIELD_MAP_MIXED_PREPROCESSOR_TAGS,
            endpoint_tables=endpoint_maps.EXAMPLE_ENDPOINT_TABLES_PER_TAG,
        )
        result = DataProviderToolkit.process_endpoint_tables(
            data_block=FreshFundamentalsDataBlock,
            endpoint_field_map=endpoint_maps.EXTENDED_ENDPOINT_FIELD_MAP_MIXED_PREPROCESSOR_TAGS,
            endpoint_tables=endpoint_maps.EXAMPLE_EXTENDED_ENDPOINT_TABLES_PER_TAG,
        )
        expected = endpoint_maps.EXAMPLE_EXTENDED_ENDPOINT_TABLES_PROCESSED

        assert result == expected

    def test_preprocessor_failing_to_convert_a_value_fails(self):
        endpoint_field_map = {
            endpoint_maps.Endpoints.CASH_FLOW_STATEMENT: {
                FundamentalDataRow.period_end_date: PreprocessedFieldMapping(
                    ['date'],
                    [DataProviderFieldPreprocessors.cast_datetime_to_date],
                ),
            },
        }
        endpoint_tables = {
            endpoint_maps.Endpoints.CASH_FLOW_STATEMENT: pyarrow.table({
                'date': [
                    '2023-01-02',
                    '',
                ],
            }),
        }

        with pytest.raises(DataProviderToolkitDataConversionError):
            DataProviderToolkit.process_endpoint_tables(
                data_block=FundamentalsDataBlock,
                endpoint_field_map=endpoint_field_map,
                endpoint_tables=endpoint_tables,
            )

    def test_preprocessing_error_names_its_endpoint_and_field(self):
        date_field_mapping = PreprocessedFieldMapping(
            ['date'],
            [DataProviderFieldPreprocessors.cast_datetime_to_date],
        )
        endpoint_field_map = {
            endpoint_maps.Endpoints.INCOME_STATEMENT: {
                FundamentalDataRow.period_end_date: date_field_mapping,
            },
            endpoint_maps.Endpoints.CASH_FLOW_STATEMENT: {
                FundamentalDataRow.period_end_date: date_field_mapping,
            },
        }
        endpoint_tables = {
            endpoint_maps.Endpoints.INCOME_STATEMENT: pyarrow.table({
                'date': [
                    '2023-01-02',
                    '2023-01-03',
                ],
            }),
            endpoint_maps.Endpoints.CASH_FLOW_STATEMENT: pyarrow.table({
                'date': [
                    '2023-01-02',
                    '',
                ],
            }),
        }

        with pytest.raises(DataProviderToolkitDataConversionError) as error_info:
            DataProviderToolkit.process_endpoint_tables(
                data_block=FundamentalsDataBlock,
                endpoint_field_map=endpoint_field_map,
                endpoint_tables=endpoint_tables,
            )
        expected_start = " ".join([
            "Error running the data provider preprocessors for FundamentalDataRow.period_end_date",
            "on the /cash-flow-statement endpoint's date values: ",
        ])

        assert str(error_info.value).startswith(expected_start)


class TestPrivateCalculateEndpointColumnRemaps:
    def test_mixed_preprocessor_tags(self):
        result = DataProviderToolkit._calculate_endpoint_column_remaps(
            FundamentalsDataBlock,
            endpoint_maps.ENDPOINT_FIELD_MAP_MIXED_PREPROCESSOR_TAGS
        )
        expected = endpoint_maps.EXAMPLE_ENDPOINT_FIELD_MAP_MIXED_PREPROCESSOR_TAGS_COLUMN_REMAPS

        assert result == expected

    def test_fields_inherited_by_extended_entity(self):
        # The inherited fields are named after the data block's extension of the entity declaring them
        result = DataProviderToolkit._calculate_endpoint_column_remaps(
            endpoint_maps.ExtendedFundamentalsDataBlock,
            endpoint_maps.EXTENDED_ENDPOINT_FIELD_MAP_MIXED_PREPROCESSOR_TAGS
        )
        expected = endpoint_maps.EXAMPLE_EXTENDED_ENDPOINT_FIELD_MAP_MIXED_PREPROCESSOR_TAGS_COLUMN_REMAPS

        assert result == expected


class TestPrivateCalculateEndpointFieldPreprocessors:
    def test_mixed_preprocessor_tags(self):
        result = DataProviderToolkit._calculate_endpoint_field_preprocessors(
            endpoint_maps.ENDPOINT_FIELD_MAP_MIXED_PREPROCESSOR_TAGS
        )
        expected = endpoint_maps.EXAMPLE_ENDPOINT_FIELD_MAP_MIXED_PREPROCESSOR_TAGS_PREPROCESSORS

        assert result == expected


class TestPrivateDropTableRowsByPrimaryKey:
    def test_single_primary_key(self):
        table = pyarrow.table({
            'primary_key': [1, 2, 3, 4],
            'other_column': [1, 2, 3, 4]
        })
        primary_keys_table = pyarrow.table({
            'primary_key': [1, 3],
        })
        result = DataProviderToolkit._drop_table_rows_by_primary_key(
            table,
            primary_keys_table,
        )
        expected = pyarrow.table({
            'primary_key': [2, 4],
            'other_column': [2, 4]
        })

        assert result.equals(expected)

    def test_multiple_primary_keys_with_none(self):
        table = pyarrow.table({
            'primary_key1': [
                datetime.date.fromisoformat('2021-01-03'),  # to drop
                datetime.date.fromisoformat('2021-01-03'),
                datetime.date.fromisoformat('2021-01-04'),
                datetime.date.fromisoformat('2021-01-04'),  # to drop
                datetime.date.fromisoformat('2021-01-05'),  # to drop
                datetime.date.fromisoformat('2021-01-05'),  # to drop
            ],
            'primary_key2': [1, None, 1, 3, 1, 4],
            'other_column1': [1, 2, 3, 4, 5, 6],
            'other_column2': [7, 7, None, None, 9, 6],
        })
        primary_keys_table = pyarrow.table({
            'primary_key1': [
                datetime.date.fromisoformat('2021-01-03'),
                datetime.date.fromisoformat('2021-01-04'),
                datetime.date.fromisoformat('2021-01-05'),
                datetime.date.fromisoformat('2021-01-05'),
            ],
            'primary_key2': [1, 3, 1, 4],
        })
        result = DataProviderToolkit._drop_table_rows_by_primary_key(
            table,
            primary_keys_table,
        )
        expected = pyarrow.table({
            'primary_key1': [
                datetime.date.fromisoformat('2021-01-03'),
                datetime.date.fromisoformat('2021-01-04'),
            ],
            'primary_key2': [None, 1],
            'other_column1': [2, 3],
            'other_column2': [7, None],
        })

        assert result.equals(expected)

    def test_returns_empty_table_without_columns_unchanged(self):
        empty_table = pyarrow.table({})
        primary_keys_table = pyarrow.table({
            'primary_key': [1, 3],
        })
        result = DataProviderToolkit._drop_table_rows_by_primary_key(
            empty_table,
            primary_keys_table,
        )

        assert result.equals(empty_table)

    def test_fails_on_missing_key_column(self):
        table = pyarrow.table({
            'primary_key': [1, 2, 3, 4],
            'other_column': [1, 2, 3, 4]
        })
        primary_keys_table = pyarrow.table({
            'missing_primary_key': [1, 3],
        })

        with pytest.raises(DataProviderToolkitRuntimeError):
            DataProviderToolkit._drop_table_rows_by_primary_key(
                table,
                primary_keys_table,
            )


class TestPrivateCreateTableFromJsonString:
    def test_market_daily_json(self):
        base_dir = pathlib.Path(__file__).parent
        relative_path = f'{base_dir}/fixtures/market_daily.json'
        json = pathlib.Path(relative_path).read_text()
        result = DataProviderToolkit._create_table_from_json_string(json)
        expected = pyarrow.table({
            'symbol': pyarrow.array(['NVDA', 'NVDA']),
            'date': pyarrow.array(
                [
                    datetime.datetime.fromisoformat('2025-11-14'),
                    datetime.datetime.fromisoformat('2025-11-13')
                ],
                type=pyarrow.timestamp('s')
            ),
            'adjOpen': pyarrow.array([182.86, 191.05]),
            'adjHigh': pyarrow.array([190.68, 191.44]),
            'adjLow': pyarrow.array([180.58, 183.85]),
            'adjClose': pyarrow.array([189.42, 186.86]),
            'volume': pyarrow.array([130626834, 206750700])
            })

        assert result.equals(expected)


class TestPrivateMergePrimaryKeySubsetsPreservingOrder:
    def test_single_column_keys(self):
        result = DataProviderToolkit._merge_primary_key_subsets_preserving_order([
            pyarrow.table({
                'date':
                    entity_tables.filing_dates,
            }),
            pyarrow.table({
                'date':
                    entity_tables.filing_dates_subset,
            }),
            pyarrow.table({
                'date':
                    entity_tables.filing_dates_shifted
            }),
        ])
        expected = pyarrow.table({
            'date': entity_tables.filing_dates_all
        })

        assert result.equals(expected)

    def test_single_column_keys_descending(self):
        result = DataProviderToolkit._merge_primary_key_subsets_preserving_order(
            [
                pyarrow.table({
                    'date':
                        reverse_pyarrow_array(entity_tables.filing_dates),
                }),
                pyarrow.table({
                    'date':
                        reverse_pyarrow_array(entity_tables.filing_dates_subset),
                }),
                pyarrow.table({
                    'date':
                        reverse_pyarrow_array(entity_tables.filing_dates_shifted)
                }),
            ],
            predominant_order_descending=True
        )
        expected = pyarrow.table({
            'date': reverse_pyarrow_array(entity_tables.filing_dates_all)
        })

        assert result.equals(expected)

    def test_compound_column_keys(self):
        result = DataProviderToolkit._merge_primary_key_subsets_preserving_order([
            entity_tables.COMPOUND_KEY_SUBSET1_TABLE,
            entity_tables.COMPOUND_KEY_SUBSET2_TABLE,
            entity_tables.COMPOUND_KEY_SUBSET3_TABLE,
        ])
        expected = entity_tables.COMPOUND_KEY_MERGED_TABLE

        assert result.equals(expected)

    def test_single_subset(self):
        result = DataProviderToolkit._merge_primary_key_subsets_preserving_order([
            entity_tables.COMPOUND_KEY_SUBSET1_TABLE
        ])
        expected = entity_tables.COMPOUND_KEY_SUBSET1_TABLE

        assert result.equals(expected)

    def test_single_column_inconsistent_order_fails(self):
        with pytest.raises(DataProviderMultiEndpointCommonDataOrderError):
            DataProviderToolkit._merge_primary_key_subsets_preserving_order([
                pyarrow.table({
                    'date':
                        entity_tables.filing_dates_inconsistent,
                }),
                pyarrow.table({
                    'date':
                        entity_tables.filing_dates_subset,
                }),
                pyarrow.table({
                    'date':
                        entity_tables.filing_dates_shifted
                }),
            ])

    def test_key_tables_with_different_column_names_fails(self):
        with pytest.raises(DataProviderToolkitRuntimeError):
            DataProviderToolkit._merge_primary_key_subsets_preserving_order([
                pyarrow.table({
                    'date':
                        entity_tables.filing_dates,
                }),
                pyarrow.table({
                    'other_date':
                        entity_tables.filing_dates_subset,
                })
            ])

    def test_key_tables_with_different_column_numbers_fails(self):
        with pytest.raises(DataProviderToolkitRuntimeError):
            DataProviderToolkit._merge_primary_key_subsets_preserving_order([
                pyarrow.table({
                    'date':
                        entity_tables.filing_dates,
                }),
                entity_tables.COMPOUND_KEY_SUBSET1_TABLE,
            ])

    def test_key_tables_with_duplicate_rows_fails(self):
        with pytest.raises(DataProviderMultiEndpointDuplicateKeysError):
            DataProviderToolkit._merge_primary_key_subsets_preserving_order([
                entity_tables.COMPOUND_KEY_MERGED_TABLE,
                entity_tables.COMPOUND_KEY_MERGED_TABLE_DUPLICATE_ROWS
            ])

    def test_nondeterministic_order_subsets_preserves_subset_order(self):
        result = DataProviderToolkit._merge_primary_key_subsets_preserving_order([
            entity_tables.COMPOUND_KEY_NONDETERMINISTIC_SUBSET1_TABLE,
            entity_tables.COMPOUND_KEY_NONDETERMINISTIC_SUBSET2_TABLE,
        ])

        assert (    # noqa: PT018
            check_if_table_preserves_row_order(
                result,
                entity_tables.COMPOUND_KEY_NONDETERMINISTIC_SUBSET1_TABLE,
            )
            and check_if_table_preserves_row_order(
                result,
                entity_tables.COMPOUND_KEY_NONDETERMINISTIC_SUBSET2_TABLE,
            )
        )


class TestPrivateProcessRemappedEndpointTables:
    def test_mixed_preprocessor_tags(self):
        result = DataProviderToolkit._process_remapped_endpoint_tables(
            FundamentalsDataBlock,
            endpoint_maps.EXAMPLE_ENDPOINT_FIELD_MAP_MIXED_PREPROCESSOR_TAGS_PREPROCESSORS,
            endpoint_maps.EXAMPLE_ENDPOINT_TABLES_PER_FIELD,
        )
        expected = endpoint_maps.EXAMPLE_ENDPOINT_TABLES_PROCESSED

        assert (    # noqa: PT018
            result[endpoint_maps.Endpoints.BALANCE_SHEET_STATEMENT].equals(
                expected[endpoint_maps.Endpoints.BALANCE_SHEET_STATEMENT]
            )
            and result[endpoint_maps.Endpoints.CASH_FLOW_STATEMENT].equals(
                expected[endpoint_maps.Endpoints.CASH_FLOW_STATEMENT]
            )
        )


class TestPrivateRemapEndpointTableColumns:
    def test_mixed_preprocessor_tags(self):
        result = DataProviderToolkit._remap_endpoint_table_columns(
            endpoint_maps.EXAMPLE_ENDPOINT_FIELD_MAP_MIXED_PREPROCESSOR_TAGS_COLUMN_REMAPS,
            endpoint_maps.EXAMPLE_ENDPOINT_TABLES_PER_TAG,
        )
        expected = endpoint_maps.EXAMPLE_ENDPOINT_TABLES_PER_FIELD

        assert (    # noqa: PT018
            result[endpoint_maps.Endpoints.BALANCE_SHEET_STATEMENT].equals(
                expected[endpoint_maps.Endpoints.BALANCE_SHEET_STATEMENT]
            )
            and result[endpoint_maps.Endpoints.CASH_FLOW_STATEMENT].equals(
                expected[endpoint_maps.Endpoints.CASH_FLOW_STATEMENT]
            )
        )
