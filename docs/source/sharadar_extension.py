"""
Sphinx extension generating the Sharadar data provider page from the provider's own field maps.

The column tables come from the provider_columns extension, so the page always lists the columns of the data blocks
Sharadar supplies and the Sharadar fields filling them, and the text around them is kept here.
"""

import functools
import importlib.util
import pathlib
import types
import typing

import sphinx.application
import sphinx.util.logging

import provider_columns
from kaxanuk.data_curator.services.data_provider_toolkit import Endpoint


# The tags the provider joins into Sharadar's rows from another table: their label, and the table they are read from
DERIVED_TAGS = {
    'currency': (
        'currency, from the tickers table',
        'tickers',
    ),
}
INTRO_TEXT = """
.. _sharadar:

Sharadar
=============================

**Sharadar** is a provider of end of day US market data, fundamentals and corporate actions, covering both
active and delisted companies, which makes it suited to point in time research free of survivorship bias.
This library integrates Sharadar's query API to access historical prices, financial statements and corporate
actions for supported instruments.

- Visit their `official documentation <https://sharadar.com/docs/intro>`_.

- View available plans: `Sharadar Pricing Plans <https://sharadar.com/subscribe>`_.

Sharadar Features
------------------

Sharadar publishes its data as tables, all read through the same query API.
Below is an overview of the types of data available through this integration.

Market Data
~~~~~~~~~~~~~~~~~

Sharadar provides historical end of day **time-series data** for:

- **Stocks**
- **Funds** (ETFs, closed-end funds and ETNs)

Each instrument supports:

- **Price fields**:

  - Open, High, Low, Close, Volume

- **Adjustment types**:

  - Split-adjusted, for every price field
  - Raw (unadjusted), for the close only
  - Dividend & split-adjusted, for the close only

Fundamentals
~~~~~~~~~~~~~~~~~

Sharadar offers **as-reported financial statements** for public companies, available in:

- **Quarterly**
- **Annual**

The supported statement types include:

- Income Statements
- Balance Sheets
- Cash Flow Statements

Statements are point in time: each filing is dated on the day it was filed and is not revised by later filings,
so every day of a run carries the latest filing available on it.

Corporate Actions
~~~~~~~~~~~~~~~~~

- **Dividends**: ex-dividend date and amount, published only adjusted for later splits. The amount as paid can
  be derived in a custom calculation.
- **Splits**: date, numerator and denominator of the split ratio.

Technical Details
~~~~~~~~~~~~~~~~~

Authentication is managed using an API key placed in the `.env` file via the variable:

.. code-block:: ini

   KNDC_API_KEY_SHARADAR=your_key_here
""".strip()
LABEL_PREFIX = 'sharadar'
LEGEND_TEXT = r"""
Hover a field to see the Sharadar table it is read from.

.. _sharadar_preprocessed_legend:

\* Fields enclosed in brackets [ ... ] with an asterisk are preprocessed into their column.

.. _sharadar_derived_legend:

† Fields read from another Sharadar table than the rest of their section.
""".strip()
LOGGER = sphinx.util.logging.getLogger(__name__)
PAGE_PATH = pathlib.Path('data_providers') / 'sharadar.rst'
PROJECT_ROOT = (pathlib.Path(__file__).parent / '..' / '..').resolve()
SHARADAR_MODULE_NAME = 'kaxanuk.data_curator.data_providers.sharadar'
SHARADAR_MODULE_PATH = PROJECT_ROOT / 'src' / 'kaxanuk' / 'data_curator' / 'data_providers' / 'sharadar.py'
TAG_HEADER = 'Sharadar Field'


def format_sharadar_definition(
    source_tags: provider_columns.SourceTags,
    *,
    endpoint_tables: dict[str, str],
    endpoints: list[Endpoint],
) -> str:
    """
    Return the definition of a field read from some Sharadar fields, each hinting at the tables they come from.

    Parameters
    ----------
    source_tags
        The Sharadar fields filling the field
    endpoint_tables
        The Sharadar table each endpoint reads, keyed by the endpoint
    endpoints
        The endpoints the Sharadar fields come from

    Returns
    -------
    The definition's reStructuredText
    """
    [first_tag, *_] = source_tags.tags

    if (
        not source_tags.is_preprocessed
        and first_tag in DERIVED_TAGS
    ):
        [derived_label, derived_table] = DERIVED_TAGS[first_tag]

        return f':abbr:`{derived_label} ({derived_table})` `† <{LABEL_PREFIX}_derived_legend_>`_'

    table_names = {
        endpoint_tables.get(
            endpoint,
            str(endpoint),
        )
        for endpoint in endpoints
    }
    tooltip = ' | '.join(
        sorted(table_names)
    )
    abbreviations = [
        f':abbr:`{tag} ({tooltip})`'
        for tag in source_tags.tags
    ]

    if not source_tags.is_preprocessed:
        return abbreviations[0]

    joined_abbreviations = ', '.join(abbreviations)

    return f'[ {joined_abbreviations} ] `* <{LABEL_PREFIX}_preprocessed_legend_>`_'


def format_sharadar_sources(
    sources: provider_columns.FieldSources,
    *,
    endpoint_tables: dict[str, str],
) -> list[str]:
    """
    Return the definitions of a field, one per distinct set of Sharadar fields filling it.

    Parameters
    ----------
    sources
        The Sharadar fields filling the field, keyed by the endpoint each of them comes from
    endpoint_tables
        The Sharadar table each endpoint reads, keyed by the endpoint

    Returns
    -------
    The reStructuredText of each definition
    """
    endpoints_by_source_tags = provider_columns.group_endpoints_by_source_tags(sources)

    return [
        format_sharadar_definition(
            source_tags,
            endpoint_tables=endpoint_tables,
            endpoints=endpoints,
        )
        for (source_tags, endpoints) in endpoints_by_source_tags.items()
    ]


def generate_sharadar_page(app: sphinx.application.Sphinx) -> None:
    """
    Write the Sharadar data provider page, with a table of the columns of each data block Sharadar supplies.

    Parameters
    ----------
    app
        The Sphinx application building the docs
    """
    sharadar_module = load_sharadar_module()
    if sharadar_module is None:
        LOGGER.warning("sharadar.rst will not be generated.")

        return

    sharadar_class = sharadar_module.Sharadar
    format_sources = functools.partial(
        format_sharadar_sources,
        endpoint_tables=sharadar_class._endpoint_tables,   # noqa: SLF001
    )
    column_tables_rst = provider_columns.build_column_tables_rst(
        sharadar_class.get_data_block_endpoint_tag_map(),
        format_sources=format_sources,
        label_prefix=LABEL_PREFIX,
        tag_header=TAG_HEADER,
        title_overrides=provider_columns.get_title_overrides(app),
    )
    page_sections = [
        INTRO_TEXT,
        column_tables_rst,
        provider_columns.COLUMNS_LEGEND,
        LEGEND_TEXT,
    ]
    page_path = pathlib.Path(app.srcdir) / PAGE_PATH
    LOGGER.info("Generating sharadar.rst at: %s", page_path)
    with page_path.open('w', encoding='utf-8') as page_file:
        page_file.write(
            '\n\n'.join(page_sections)
        )
        page_file.write('\n')


def load_sharadar_module() -> types.ModuleType | None:
    """
    Load the Sharadar data provider module from its source file.

    Returns
    -------
    The loaded module, or None if it couldn't be loaded
    """
    try:
        spec = importlib.util.spec_from_file_location(
            SHARADAR_MODULE_NAME,
            SHARADAR_MODULE_PATH,
        )
        if (
            spec is None
            or spec.loader is None
        ):
            return None

        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    except FileNotFoundError:
        LOGGER.error("Could not find file %s", SHARADAR_MODULE_PATH)

        return None
    except (
        AttributeError,
        ImportError,
        SyntaxError,
    ) as error:
        LOGGER.error("Error loading sharadar.py: %s", error)

        return None

    LOGGER.info("Successfully loaded Sharadar module: %s", module.__file__)

    return module


def setup(app: sphinx.application.Sphinx) -> dict[str, typing.Any]:
    """
    Register the generation of the Sharadar page once the builder is ready.

    Parameters
    ----------
    app
        The Sphinx application building the docs

    Returns
    -------
    The extension's metadata
    """
    app.setup_extension('provider_columns')
    app.connect(
        'builder-inited',
        generate_sharadar_page,
    )

    return {
        'parallel_read_safe': True,
        'parallel_write_safe': True,
        'version': '0.1',
    }
