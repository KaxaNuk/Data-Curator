__all__ = [
    'DividendData',
    'DividendDataRow',
    'DividendsDataBlock',
]


import typing

from kaxanuk.data_curator.data_blocks.base_data_block import (
    BaseDataBlock,
    ConsolidatedFieldsTable,
    ConsolidationMethodMap,
    DatedValueField,
    DatedValueFieldMap,
    FieldValueToEntityMap,
    PrefixEntityMap,
)
from .dividend_data import DividendData
from .dividend_data_row import DividendDataRow
from kaxanuk.data_curator.exceptions import (
    DataBlockEmptyError,
    DataBlockEntityPackingError,
    EntityProcessingError,
    EntityValueError,
)
from kaxanuk.data_curator.modules.clock_sync_methods import (
    ConsolidationMethods,
    DownscaleMethods,
)


class DividendsDataBlock(BaseDataBlock):
    # each dividend date takes effect from the master clock row in progress, or the next one if it falls between them:
    clock_downscale_method = DownscaleMethods.group_by_next_period_end
    clock_spec_field = DividendData.clock_spec
    clock_sync_field = DividendDataRow.ex_dividend_date
    # the dividend dates are instants, which never get upscaled:
    clock_upscale_method = None
    # each dated value column shows a value on the dates of one of the date fields:
    dated_value_fields: typing.ClassVar[DatedValueFieldMap] = {
        'declaration_date_dividend': DatedValueField(
            date_field=DividendDataRow.declaration_date,
            value_field=DividendDataRow.dividend,
        ),
        'declaration_date_dividend_split_adjusted': DatedValueField(
            date_field=DividendDataRow.declaration_date,
            value_field=DividendDataRow.dividend_split_adjusted,
        ),
        'ex_dividend_date_dividend': DatedValueField(
            date_field=DividendDataRow.ex_dividend_date,
            value_field=DividendDataRow.dividend,
        ),
        'ex_dividend_date_dividend_split_adjusted': DatedValueField(
            date_field=DividendDataRow.ex_dividend_date,
            value_field=DividendDataRow.dividend_split_adjusted,
        ),
        'record_date_dividend': DatedValueField(
            date_field=DividendDataRow.record_date,
            value_field=DividendDataRow.dividend,
        ),
        'record_date_dividend_split_adjusted': DatedValueField(
            date_field=DividendDataRow.record_date,
            value_field=DividendDataRow.dividend_split_adjusted,
        ),
        'payment_date_dividend': DatedValueField(
            date_field=DividendDataRow.payment_date,
            value_field=DividendDataRow.dividend,
        ),
        'payment_date_dividend_split_adjusted': DatedValueField(
            date_field=DividendDataRow.payment_date,
            value_field=DividendDataRow.dividend_split_adjusted,
        ),
    }
    # every field is listed, so any new field needs its own method:
    downscale_consolidation_methods: typing.ClassVar[ConsolidationMethodMap] = {
        DividendDataRow.declaration_date: ConsolidationMethods.last,
        DividendDataRow.ex_dividend_date: ConsolidationMethods.last,
        DividendDataRow.record_date: ConsolidationMethods.last,
        DividendDataRow.payment_date: ConsolidationMethods.last,
        DividendDataRow.dividend: ConsolidationMethods.sum,
        DividendDataRow.dividend_split_adjusted: ConsolidationMethods.sum,
    }
    # groups by identifier type; only one identifier type per configuration is supported:
    grouping_identifier_field = DividendData.main_identifier
    main_entity = DividendData
    prefix_entity_map: typing.ClassVar[PrefixEntityMap] = {
        'd': DividendDataRow,
    }
    rows_field = DividendData.rows

    @classmethod
    def assemble_entities_from_consolidated_table(
        cls,
        *,
        consolidated_table: ConsolidatedFieldsTable,
        common_field_data: FieldValueToEntityMap,
    ) -> DividendData:
        common_dividend_fields = common_field_data[DividendData]
        identifier = common_dividend_fields[DividendData.main_identifier]

        if not cls.validate_column_sorted_without_duplicates(
            consolidated_table[
                cls.get_field_qualified_name(cls.clock_sync_field)
            ]
        ):
            msg = f"Dividend data unordered or duplicate dates received for {identifier.identifier}"

            raise EntityProcessingError(msg)

        try:
            dividend_rows = cls.pack_rows_entities_from_consolidated_table(
                consolidated_table
            )
        except DataBlockEntityPackingError as error:
            msg = "Dividend data processing error"

            raise EntityProcessingError(msg) from error

        try:
            if not dividend_rows:
                msg = f"No rows could be processed by the {cls.__name__} data block for {identifier.identifier}"

                raise DataBlockEmptyError(msg)

            data_entity = DividendData(
                main_identifier=common_dividend_fields[DividendData.main_identifier],
                clock_spec=common_dividend_fields[DividendData.clock_spec],
                rows=typing.cast(
                    dict[str, DividendDataRow],
                    dividend_rows,
                ),
            )
        except (
            DataBlockEmptyError,
            EntityValueError
        ) as error:
            msg = f"Dividend data processing error for {identifier.identifier}"

            raise EntityProcessingError(msg) from error

        return data_entity
