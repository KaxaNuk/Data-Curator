"""
Sphinx extension generating the column tables of the data provider pages, shared by every provider's extension.

The tables list the columns each data block exposes, as its get_column_fields() method declares them, and the provider
tags filling each of them, as the provider's get_data_block_endpoint_tag_map() method declares them, so the pages need
no declarations of their own. The tables leave out the columns the provider doesn't supply, and each provider
extension only formats its own tags, through the formatter it passes to build_column_tables_rst().

The section titles derive from the class names of the data blocks and their entities, and the
provider_columns_title_overrides setting in conf.py replaces any of them, keyed by the prefix of the section's columns.
"""

import collections.abc
import dataclasses
import re
import typing

import sphinx.application

from kaxanuk.data_curator.data_blocks.base_data_block import (
    BaseDataBlock,
    DatedValueField,
    EntityField,
)
from kaxanuk.data_curator.services.data_provider_toolkit import (
    DataBlockEndpointTagMap,
    Endpoint,
    EndpointFieldMap,
    PreprocessedFieldMapping,
    TagName,
)


type FieldSources = dict[   # the provider tags filling an entity field, keyed by the endpoint they come from
    Endpoint,
    TagName | PreprocessedFieldMapping
]
type SourcesFormatter = collections.abc.Callable[   # formats the tags filling a supplied field, one line per definition
    [FieldSources],
    list[str]
]

COLUMN_HEADER = 'Data Curator Column'
COLUMNS_LEGEND = """
Data Processing
---------------

The tables only list the columns the provider supplies, so the columns of their data blocks missing from them are
always empty.

The columns of a table with a *Dated By* field show each of their values on the date that field holds, so the values
missing their date never show.
""".strip()
DATED_BY_HEADER = 'Dated By'
SECTION_UNDERLINE = '-'
SUBSECTION_UNDERLINE = '~'
TITLE_OVERRIDES_CONFIG_NAME = 'provider_columns_title_overrides'


@dataclasses.dataclass(frozen=True, slots=True)
class ColumnTable:
    """
    The columns of one of a data block's prefixes, with the provider's map of the fields filling them.
    """
    columns: dict[str, DatedValueField]
    endpoint_field_map: EndpointFieldMap
    is_subsection: bool
    prefix: str
    # whether the data block declares the date field of each of its columns, in its dated_value_fields:
    shows_dates: bool
    title: str


@dataclasses.dataclass(frozen=True, order=True, slots=True)
class SourceTags:
    """
    The tags a provider maps to a field from an endpoint, and whether they go through preprocessors.
    """
    is_preprocessed: bool
    tags: tuple[TagName, ...]


def build_column_tables(
    data_block_endpoint_tag_map: DataBlockEndpointTagMap,
    *,
    title_overrides: dict[str, str],
) -> list[ColumnTable]:
    """
    Return the column tables of each of a provider's data blocks, in the provider's order.

    Each data block gets one table per prefix, the first one for its main prefix and the rest as its subsections,
    listing only the columns the provider supplies.

    Parameters
    ----------
    data_block_endpoint_tag_map
        The provider's endpoint field maps, keyed by the data block each of them supplies
    title_overrides
        The titles replacing the derived ones, keyed by the prefix of their table's columns

    Returns
    -------
    The column tables of every prefix of every data block the provider supplies
    """
    column_tables = []
    for (data_block, endpoint_field_map) in data_block_endpoint_tag_map.items():
        column_tables.extend(
            _build_data_block_column_tables(
                data_block,
                endpoint_field_map=endpoint_field_map,
                title_overrides=title_overrides,
            )
        )

    return column_tables


def build_column_tables_rst(
    data_block_endpoint_tag_map: DataBlockEndpointTagMap,
    *,
    format_sources: SourcesFormatter,
    label_prefix: str,
    tag_header: str,
    title_overrides: dict[str, str],
) -> str:
    """
    Return the reStructuredText of the sections listing the columns of each of a provider's data blocks.

    Each section gets the label `<label_prefix>_<prefix>_columns`, so the rest of the docs can reference it.

    Parameters
    ----------
    data_block_endpoint_tag_map
        The provider's endpoint field maps, keyed by the data block each of them supplies
    format_sources
        The provider's formatter of the tags filling a supplied field, returning one line per definition
    label_prefix
        The prefix of the sections' labels, unique to the provider's page
    tag_header
        The header of the tables' provider tag column
    title_overrides
        The titles replacing the derived ones, keyed by the prefix of their table's columns

    Returns
    -------
    The sections of every column table, each with its title and its table
    """
    column_tables = build_column_tables(
        data_block_endpoint_tag_map,
        title_overrides=title_overrides,
    )
    lines = []
    for column_table in column_tables:
        lines.extend(
            _build_column_table_lines(
                column_table,
                format_sources=format_sources,
                label_prefix=label_prefix,
                tag_header=tag_header,
            )
        )

    return '\n'.join(lines)


def derive_data_block_title(data_block: type[BaseDataBlock]) -> str:
    """
    Return the title of a data block's section, made of the words of its class name without its DataBlock suffix.

    Parameters
    ----------
    data_block
        The data block whose section title we want

    Returns
    -------
    The words of the data block's name, for example "Market Daily" for MarketDailyDataBlock
    """
    data_block_name = data_block.__name__.removesuffix('DataBlock')

    return _split_words(data_block_name)


def derive_prefix_title(
    data_block: type[BaseDataBlock],
    prefix: str,
) -> str:
    """
    Return the title of the section of a data block's prefix, made of the words of its entity's class name.

    The name of the entity keying the data block's rows is left out when the prefix's entity name starts with it.

    Parameters
    ----------
    data_block
        The data block the prefix belongs to
    prefix
        The prefix whose section title we want

    Returns
    -------
    The words of the prefix entity's name, for example "Balance Sheet" for FundamentalDataRowBalanceSheet
    """
    row_entity = data_block.get_field_entity(data_block.clock_sync_field)
    prefix_entity_name = data_block.prefix_entity_map[prefix].__name__
    specific_name = prefix_entity_name.removeprefix(row_entity.__name__)

    if not specific_name:
        return _split_words(prefix_entity_name)

    return _split_words(specific_name)


def get_field_sources(
    field: EntityField,
    endpoint_field_map: EndpointFieldMap,
) -> FieldSources:
    """
    Return the tags a provider maps to an entity field, keyed by the endpoint each of them comes from.

    Parameters
    ----------
    field
        The entity field whose tags we want
    endpoint_field_map
        The provider's map of each endpoint's tags to the entity fields they fill

    Returns
    -------
    The tag or preprocessed tags of each endpoint filling the field, or an empty dict if no endpoint does
    """
    return {
        endpoint: field_map[field]
        for (endpoint, field_map) in endpoint_field_map.items()
        if field in field_map
    }


def get_source_tags(mapping: TagName | PreprocessedFieldMapping) -> SourceTags:
    """
    Return the tags of a provider's field mapping, and whether they go through preprocessors.

    Parameters
    ----------
    mapping
        The tag, or preprocessed tags, a provider maps to a field

    Returns
    -------
    The mapping's tags
    """
    if isinstance(mapping, PreprocessedFieldMapping):
        preprocessed_tags = tuple(
            str(tag)
            for tag in mapping.tags
        )

        return SourceTags(
            is_preprocessed=True,
            tags=preprocessed_tags,
        )

    return SourceTags(
        is_preprocessed=False,
        tags=(
            str(mapping),
        ),
    )


def get_title_overrides(app: sphinx.application.Sphinx) -> dict[str, str]:
    """
    Return the section titles conf.py sets in place of the derived ones, keyed by the prefix of their table's columns.

    Parameters
    ----------
    app
        The Sphinx application building the docs

    Returns
    -------
    The overriding titles
    """
    return dict(
        getattr(
            app.config,
            TITLE_OVERRIDES_CONFIG_NAME,
        )
    )


def group_endpoints_by_source_tags(sources: FieldSources) -> dict[SourceTags, list[Endpoint]]:
    """
    Return the endpoints filling a field, grouped by the tags they fill it from, sorted by those tags.

    Parameters
    ----------
    sources
        The tags filling the field, keyed by the endpoint each of them comes from

    Returns
    -------
    The endpoints mapping each distinct set of tags to the field
    """
    endpoints_by_source_tags: dict[SourceTags, list[Endpoint]] = {}
    for (endpoint, mapping) in sources.items():
        source_tags = get_source_tags(mapping)
        if source_tags not in endpoints_by_source_tags:
            endpoints_by_source_tags[source_tags] = []

        endpoints_by_source_tags[source_tags].append(endpoint)

    return dict(
        sorted(
            endpoints_by_source_tags.items()
        )
    )


def setup(app: sphinx.application.Sphinx) -> dict[str, typing.Any]:
    """
    Register the setting overriding the section titles, for the provider extensions to read.

    Parameters
    ----------
    app
        The Sphinx application building the docs

    Returns
    -------
    The extension's metadata
    """
    app.add_config_value(
        TITLE_OVERRIDES_CONFIG_NAME,
        {},
        'env',
        types=[dict],
    )

    return {
        'parallel_read_safe': True,
        'parallel_write_safe': True,
        'version': '0.1',
    }


def _build_cell_lines(definitions: list[str]) -> list[str]:
    """
    Return the lines of a list table cell holding a field's definitions, as a nested list when there are several.

    Parameters
    ----------
    definitions
        The formatted definitions of the field, at least one

    Returns
    -------
    The lines of the cell
    """
    if len(definitions) == 1:
        return [
            f'     - {definitions[0]}',
        ]

    nested_lines = [
        f'       - {definition}'
        for definition in definitions[1:]
    ]

    return [
        f'     - - {definitions[0]}',
        *nested_lines,
    ]


def _build_column_table_lines(
    column_table: ColumnTable,
    *,
    format_sources: SourcesFormatter,
    label_prefix: str,
    tag_header: str,
) -> list[str]:
    """
    Return the lines of a column table's section: its label, its title, and its list table if it has any columns.

    Parameters
    ----------
    column_table
        The column table whose section we want
    format_sources
        The provider's formatter of the tags filling a supplied field, returning one line per definition
    label_prefix
        The prefix of the section's label, unique to the provider's page
    tag_header
        The header of the table's provider tag column

    Returns
    -------
    The lines of the section, ending with a blank line
    """
    if column_table.is_subsection:
        underline = SUBSECTION_UNDERLINE * len(column_table.title)
    else:
        underline = SECTION_UNDERLINE * len(column_table.title)

    heading_lines = [
        f'.. _{label_prefix}_{column_table.prefix}_columns:',
        '',
        column_table.title,
        underline,
        '',
    ]

    # A main section without columns of its own only heads its subsections
    if not column_table.columns:
        return heading_lines

    lines = [
        *heading_lines,
        '.. list-table::',
        '   :header-rows: 1',
        '',
        f'   * - {COLUMN_HEADER}',
        f'     - {tag_header}',
    ]
    if column_table.shows_dates:
        lines.append(f'     - {DATED_BY_HEADER}')

    for (column, dated_value_field) in column_table.columns.items():
        value_sources = get_field_sources(
            dated_value_field.value_field,
            column_table.endpoint_field_map,
        )
        lines.append(f'   * - {column}')
        lines.extend(
            _build_cell_lines(
                format_sources(value_sources)
            )
        )
        if column_table.shows_dates:
            date_sources = get_field_sources(
                dated_value_field.date_field,
                column_table.endpoint_field_map,
            )
            lines.extend(
                _build_cell_lines(
                    format_sources(date_sources)
                )
            )

    lines.append('')

    return lines


def _build_data_block_column_tables(
    data_block: type[BaseDataBlock],
    *,
    endpoint_field_map: EndpointFieldMap,
    title_overrides: dict[str, str],
) -> list[ColumnTable]:
    """
    Return the column tables of a data block's prefixes, listing only the columns the provider supplies.

    The subsections without any supplied columns are left out, and so is the whole data block when none of its tables
    has any, while its main section stays as the heading of its subsections even without any columns of its own.

    Parameters
    ----------
    data_block
        The data block whose column tables we want
    endpoint_field_map
        The provider's map of each endpoint's tags to the entity fields they fill
    title_overrides
        The titles replacing the derived ones, keyed by the prefix of their table's columns

    Returns
    -------
    The column tables of the data block's prefixes, starting with its main one
    """
    column_fields = data_block.get_column_fields()
    main_prefix = _get_main_prefix(data_block)
    shows_dates = bool(data_block.dated_value_fields)
    column_tables = []
    for prefix in _get_ordered_prefixes(data_block):
        supplied_columns = {
            column: dated_value_field
            for (column, dated_value_field) in column_fields.items()
            if (
                column.startswith(f'{prefix}_')
                and _is_column_supplied(
                    dated_value_field,
                    endpoint_field_map=endpoint_field_map,
                    shows_dates=shows_dates,
                )
            )
        }
        is_subsection = (prefix != main_prefix)
        if (
            is_subsection
            and not supplied_columns
        ):
            continue

        if is_subsection:
            derived_title = derive_prefix_title(
                data_block,
                prefix,
            )
        else:
            derived_title = derive_data_block_title(data_block)

        column_tables.append(
            ColumnTable(
                columns=supplied_columns,
                endpoint_field_map=endpoint_field_map,
                is_subsection=is_subsection,
                prefix=prefix,
                shows_dates=shows_dates,
                title=title_overrides.get(
                    prefix,
                    derived_title,
                ),
            )
        )

    has_supplied_columns = any(
        column_table.columns
        for column_table in column_tables
    )

    if not has_supplied_columns:
        return []

    return column_tables


def _get_main_prefix(data_block: type[BaseDataBlock]) -> str:
    """
    Return the main prefix of a data block, which is its shortest one, as all the others start with it.

    Parameters
    ----------
    data_block
        The data block whose main prefix we want

    Returns
    -------
    The data block's main prefix
    """
    return min(
        data_block.prefix_entity_map,
        key=len,
    )


def _get_ordered_prefixes(data_block: type[BaseDataBlock]) -> list[str]:
    """
    Return the prefixes of a data block, starting with its main one, followed by the others in their declared order.

    Parameters
    ----------
    data_block
        The data block whose prefixes we want

    Returns
    -------
    The data block's prefixes
    """
    main_prefix = _get_main_prefix(data_block)
    other_prefixes = [
        prefix
        for prefix in data_block.prefix_entity_map
        if prefix != main_prefix
    ]

    return [
        main_prefix,
        *other_prefixes,
    ]


def _is_column_supplied(
    dated_value_field: DatedValueField,
    *,
    endpoint_field_map: EndpointFieldMap,
    shows_dates: bool,
) -> bool:
    """
    Return whether the provider supplies a column's values, and also its dates if its table shows them.

    Parameters
    ----------
    dated_value_field
        The fields of the column
    endpoint_field_map
        The provider's map of each endpoint's tags to the entity fields they fill
    shows_dates
        Whether the column's table shows the date field of each column

    Returns
    -------
    Whether the provider supplies the column
    """
    value_sources = get_field_sources(
        dated_value_field.value_field,
        endpoint_field_map,
    )
    date_sources = get_field_sources(
        dated_value_field.date_field,
        endpoint_field_map,
    )

    return (
        bool(value_sources)
        and (
            not shows_dates
            or bool(date_sources)
        )
    )


def _split_words(name: str) -> str:
    """
    Return a CapWords name split into its words, keeping acronyms together.

    Parameters
    ----------
    name
        The CapWords name to split

    Returns
    -------
    The words of the name separated by spaces, for example "FRED Indicators" for FREDIndicators
    """
    return re.sub(
        r'(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])',
        ' ',
        name,
    )
