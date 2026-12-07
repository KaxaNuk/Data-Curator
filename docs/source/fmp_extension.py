"""
Sphinx extension generating the Financial Modeling Prep data provider page from the provider's own field maps.

The column tables come from the provider_columns extension, so the page always lists the columns of the data blocks
FMP supplies and the FMP tags filling them, and the text around them is kept here.
"""

import importlib.util
import pathlib
import types
import typing

import sphinx.application
import sphinx.util.logging

import provider_columns
from kaxanuk.data_curator.services.data_provider_toolkit import Endpoint


FMP_MODULE_NAME = 'kaxanuk.data_curator.data_providers.financial_modeling_prep'
PROJECT_ROOT = (pathlib.Path(__file__).parent / '..' / '..').resolve()
FMP_MODULE_PATH = PROJECT_ROOT / 'src' / 'kaxanuk' / 'data_curator' / 'data_providers' / 'financial_modeling_prep.py'
INTRO_TEXT = """
.. _fmp:

Financial Modeling Prep
=============================

**FMP** is a trusted provider of stock market and financial data,
offering a wide range of standardized and audited financial information.
This library integrates FMP's API to access historical market prices and
core financial statements for supported instruments.

- Visit their `official documentation <https://site.financialmodelingprep.com/developer/docs/stable>`_.
- View available plans through our referral link: `FMP Pricing Plans`_

.. _FMP Pricing Plans: https://site.financialmodelingprep.com/pricing-plans?couponCode=xss2L2sI


FMP Features
-------------

FMP offers a wide range of financial and market data through a unified REST API.
Below is an overview of the types of data available through this integration.

Market Data
~~~~~~~~~~~~~~~~~

FMP provides historical **time-series data** for multiple asset classes:

- **Stocks**
- **ETFs**
- **Indexes**
- **Cryptocurrencies**
- **Commodities**
- **Forex**

Each asset class supports:

- **Price fields**:
  - Open, High, Low, Close, Volume, VWAP
- **Adjustment types**:
  - Raw (unadjusted)
  - Split-adjusted
  - Dividend & split-adjusted

Fundamentals
~~~~~~~~~~~~~~~~~

FMP offers **audited and standardized financial statements** for public companies, available in:

- **Quarterly**
- **Annual**

The supported statement types include:

- Income Statements
- Balance Sheets
- Cash Flow Statements

Technical Details
~~~~~~~~~~~~~~~~~

This library uses FMP's REST endpoints to fetch:

- Time series for historical price data.
- Standardized fundamentals via financial statements.
- Fully configurable columns and date ranges.

Authentication is managed using an API key placed in the `.env` file via the variable:

.. code-block:: ini

   KNDC_API_KEY_FMP=your_key_here
""".strip()
LABEL_PREFIX = 'fmp'
LEGEND_TEXT = r"""
Hover a tag to see the FMP endpoints it is read from.

.. _fmp_preprocessed_legend:

\* Tags enclosed in brackets [ ... ] with an asterisk are preprocessed into their column.
""".strip()
LOGGER = sphinx.util.logging.getLogger(__name__)
PAGE_PATH = pathlib.Path('data_providers') / 'financial_modeling_prep.rst'
TAG_HEADER = 'FMP Tag'


def format_fmp_definition(
    source_tags: provider_columns.SourceTags,
    endpoints: list[Endpoint],
) -> str:
    """
    Return the definition of a field read from some FMP tags, each hinting at the endpoint URLs they come from.

    Parameters
    ----------
    source_tags
        The FMP tags filling the field
    endpoints
        The endpoints those tags come from

    Returns
    -------
    The definition's reStructuredText
    """
    endpoint_urls = sorted(
        str(endpoint)
        for endpoint in endpoints
    )
    tooltip = ' | '.join(endpoint_urls)
    abbreviations = [
        f':abbr:`{tag} ({tooltip})`'
        for tag in source_tags.tags
    ]

    if not source_tags.is_preprocessed:
        return abbreviations[0]

    joined_abbreviations = ', '.join(abbreviations)

    return f'[ {joined_abbreviations} ] `* <{LABEL_PREFIX}_preprocessed_legend_>`_'


def format_fmp_sources(sources: provider_columns.FieldSources) -> list[str]:
    """
    Return the definitions of a field, one per distinct set of FMP tags filling it.

    Parameters
    ----------
    sources
        The FMP tags filling the field, keyed by the endpoint each of them comes from

    Returns
    -------
    The reStructuredText of each definition
    """
    endpoints_by_source_tags = provider_columns.group_endpoints_by_source_tags(sources)

    return [
        format_fmp_definition(
            source_tags,
            endpoints,
        )
        for (source_tags, endpoints) in endpoints_by_source_tags.items()
    ]


def generate_fmp_page(app: sphinx.application.Sphinx) -> None:
    """
    Write the FMP data provider page, with a table of the columns of each data block FMP supplies.

    Parameters
    ----------
    app
        The Sphinx application building the docs
    """
    fmp_module = load_fmp_module()
    if fmp_module is None:
        LOGGER.warning("financial_modeling_prep.rst will not be generated.")

        return

    column_tables_rst = provider_columns.build_column_tables_rst(
        fmp_module.FinancialModelingPrep.get_data_block_endpoint_tag_map(),
        format_sources=format_fmp_sources,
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
    LOGGER.info("Generating financial_modeling_prep.rst at: %s", page_path)
    with page_path.open('w', encoding='utf-8') as page_file:
        page_file.write(
            '\n\n'.join(page_sections)
        )
        page_file.write('\n')


def load_fmp_module() -> types.ModuleType | None:
    """
    Load the FMP data provider module from its source file.

    Returns
    -------
    The loaded module, or None if it couldn't be loaded
    """
    try:
        spec = importlib.util.spec_from_file_location(
            FMP_MODULE_NAME,
            FMP_MODULE_PATH,
        )
        if (
            spec is None
            or spec.loader is None
        ):
            return None

        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    except FileNotFoundError:
        LOGGER.error("Could not find file %s", FMP_MODULE_PATH)

        return None
    except (
        AttributeError,
        ImportError,
        SyntaxError,
    ) as error:
        LOGGER.error("Error loading financial_modeling_prep.py: %s", error)

        return None

    LOGGER.info("Successfully loaded FMP module: %s", module.__file__)

    return module


def setup(app: sphinx.application.Sphinx) -> dict[str, typing.Any]:
    """
    Register the generation of the FMP page once the builder is ready.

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
        generate_fmp_page,
    )

    return {
        'parallel_read_safe': True,
        'parallel_write_safe': True,
        'version': '0.1',
    }
