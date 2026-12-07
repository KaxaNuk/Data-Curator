"""
Sphinx extension generating the LSEG Workspace data provider page from the provider's own field maps.

The column tables come from the provider_columns extension, so the page always lists the columns of the data blocks
LSEG supplies and the TR fields filling them, and the text around them is kept here. The provider maps its fields to
the column names of LSEG's responses, so the TR field each of those columns comes from is looked up in the provider's
*_FIELDS_LIST attributes.
"""

import functools
import importlib.util
import pathlib
import re
import sys
import types
import typing

import sphinx.application
import sphinx.util.logging

import provider_columns


CALCULATED_MARKER = '*(calculated internally)*'
# Maps each LSEG API response column name to its position inside the
# corresponding *_FIELDS_LIST on LsegWorkspace.
# None = field is computed internally by the Data Curator; no LSEG TR field.
# Update this dict when a new column is added to lseg_workspace.py.
COLUMN_FIELDS_LIST_POSITIONS: dict[str, tuple[str, int] | None] = {
    # ── Market Data ───────────────────────────────────────────────────────────
    # Source: MARKET_DATA_FIELDS_LIST
    "Date": ("MARKET_DATA_FIELDS_LIST", 0),
    "Open Price": ("MARKET_DATA_FIELDS_LIST", 1),
    "High Price": ("MARKET_DATA_FIELDS_LIST", 2),
    "Low Price": ("MARKET_DATA_FIELDS_LIST", 3),
    "Close Price": ("MARKET_DATA_FIELDS_LIST", 4),
    "Open Price_split": ("MARKET_DATA_FIELDS_LIST", 5),
    "High Price_split": ("MARKET_DATA_FIELDS_LIST", 6),
    "Low Price_split": ("MARKET_DATA_FIELDS_LIST", 7),
    "Close Price_split": ("MARKET_DATA_FIELDS_LIST", 8),
    "Volume": ("MARKET_DATA_FIELDS_LIST", 9),
    "VWAP": ("MARKET_DATA_FIELDS_LIST", 10),
    "Open Price_div_split": None,
    "High Price_div_split": None,
    "Low Price_div_split": None,
    "Close Price_div_split": None,

    # ── Dividends ─────────────────────────────────────────────────────────────
    # Source: DIVIDEND_FIELDS_LIST
    "Dividend Ex Date": ("DIVIDEND_FIELDS_LIST", 0),
    "Dividend Pay Date": ("DIVIDEND_FIELDS_LIST", 1),
    "Dividend Record Date": ("DIVIDEND_FIELDS_LIST", 2),
    "Dividend Announcement Date": ("DIVIDEND_FIELDS_LIST", 3),
    "Gross Dividend Amount": ("DIVIDEND_FIELDS_LIST", 4),
    "Adjusted Gross Dividend Amount": ("DIVIDEND_FIELDS_LIST", 5),

    # ── Splits ────────────────────────────────────────────────────────────────
    # Source: SPLIT_FIELDS_LIST
    "Capital Change Ex Date": ("SPLIT_FIELDS_LIST", 0),
    "Terms New Shares": ("SPLIT_FIELDS_LIST", 1),
    "Terms Old Shares": ("SPLIT_FIELDS_LIST", 2),

    # ── Fundamentals — row-level ──────────────────────────────────────────────
    # Source: INCOME_STATEMENT_FIELDS_LIST[0:2]
    "Original Announcement Date Time": ("INCOME_STATEMENT_FIELDS_LIST", 0),
    "Period End Date": ("INCOME_STATEMENT_FIELDS_LIST", 1),
    "Fiscal Period": None,
    "Fiscal Year": None,
    "Currency": None,

    # ── Income Statement ──────────────────────────────────────────────────────
    # Source: INCOME_STATEMENT_FIELDS_LIST
    "Earnings before Interest & Taxes (EBIT)":
        ("INCOME_STATEMENT_FIELDS_LIST", 2),
    "Earnings before Interest Taxes Depreciation & Amortization":
        ("INCOME_STATEMENT_FIELDS_LIST", 3),
    "EPS - Basic - incl Extraordinary Items, Common - Total":
        ("INCOME_STATEMENT_FIELDS_LIST", 4),
    "EPS - Diluted - incl Extraordinary Items, Common - Total":
        ("INCOME_STATEMENT_FIELDS_LIST", 5),
    "Income Available to Common Shares":
        ("INCOME_STATEMENT_FIELDS_LIST", 6),
    "Net Income after Tax":
        ("INCOME_STATEMENT_FIELDS_LIST", 7),
    "Interest & Dividend Income/(Expense) - Net - Finance":
        ("INCOME_STATEMENT_FIELDS_LIST", 8),
    "Operating Profit before Non-Recurring Income/Expense":
        ("INCOME_STATEMENT_FIELDS_LIST", 9),
    "Revenue from Business Activities - Total":
        ("INCOME_STATEMENT_FIELDS_LIST", 10),
    "Shares used to calculate Basic EPS - Total":
        ("INCOME_STATEMENT_FIELDS_LIST", 11),
    "Normalized Net Income from Continuing Operations":
        ("INCOME_STATEMENT_FIELDS_LIST", 12),
    "Operating Expenses - Total":
        ("INCOME_STATEMENT_FIELDS_LIST", 13),
    "Cost of Operating Revenue":
        ("INCOME_STATEMENT_FIELDS_LIST", 14),
    "Depreciation & Amortization":
        ("INCOME_STATEMENT_FIELDS_LIST", 15),
    "Discontinued Operations Net - Total - Income/(Expense)":
        ("INCOME_STATEMENT_FIELDS_LIST", 16),
    "Selling General & Administrative Expenses":
        ("INCOME_STATEMENT_FIELDS_LIST", 17),
    "Gross Revenue from Business Activities - Total":
        ("INCOME_STATEMENT_FIELDS_LIST", 18),
    "Income before Taxes":
        ("INCOME_STATEMENT_FIELDS_LIST", 19),
    "Excise Tax Expense":
        ("INCOME_STATEMENT_FIELDS_LIST", 20),
    "Interest Expense":
        ("INCOME_STATEMENT_FIELDS_LIST", 21),
    "Interest & Dividend Income - Finance - Total":
        ("INCOME_STATEMENT_FIELDS_LIST", 22),
    "Earnings Adjustments to Net Income - Other Expense/(Income)":
        ("INCOME_STATEMENT_FIELDS_LIST", 23),
    "Other Non-Operating Income/(Expense) - Total":
        ("INCOME_STATEMENT_FIELDS_LIST", 24),
    "Operating Expenses":
        ("INCOME_STATEMENT_FIELDS_LIST", 25),
    "Other Operating Expense":
        ("INCOME_STATEMENT_FIELDS_LIST", 26),
    "Adjustments to Net Income - Other":
        ("INCOME_STATEMENT_FIELDS_LIST", 27),
    "Research & Development Expense":
        ("INCOME_STATEMENT_FIELDS_LIST", 28),
    "Advertising Expense":
        ("INCOME_STATEMENT_FIELDS_LIST", 29),
    "Selling General & Administrative Expenses - Total":
        ("INCOME_STATEMENT_FIELDS_LIST", 30),
    "Shares used to calculate Diluted EPS - Total":
        ("INCOME_STATEMENT_FIELDS_LIST", 31),

    # ── Balance Sheet ─────────────────────────────────────────────────────────
    # Source: BALANCE_SHEET_FIELDS_LIST
    "Total Assets":
        ("BALANCE_SHEET_FIELDS_LIST", 0),
    "Total Liabilities":
        ("BALANCE_SHEET_FIELDS_LIST", 1),
    "Common Equity - Total":
        ("BALANCE_SHEET_FIELDS_LIST", 2),
    "Retained Earnings - Total":
        ("BALANCE_SHEET_FIELDS_LIST", 3),
    "Total Current Assets":
        ("BALANCE_SHEET_FIELDS_LIST", 4),
    "Total Current Liabilities":
        ("BALANCE_SHEET_FIELDS_LIST", 5),
    "Debt - Total":
        ("BALANCE_SHEET_FIELDS_LIST", 6),
    "Net Debt":
        ("BALANCE_SHEET_FIELDS_LIST", 7),
    "Debt - Long-Term - Total":
        ("BALANCE_SHEET_FIELDS_LIST", 8),
    "Preferred Shareholders Equity":
        ("BALANCE_SHEET_FIELDS_LIST", 9),
    "Comprehensive Income - Accumulated - Total":
        ("BALANCE_SHEET_FIELDS_LIST", 10),
    "Common Stock - Additional Paid in Capital":
        ("BALANCE_SHEET_FIELDS_LIST", 11),
    "Capitalized Lease Obligations - Long-Term":
        ("BALANCE_SHEET_FIELDS_LIST", 12),
    "Capital Lease Obligations - Long-Term":
        ("BALANCE_SHEET_FIELDS_LIST", 12),
    "Cash & Cash Equivalents - Total":
        ("BALANCE_SHEET_FIELDS_LIST", 13),
    "Cash & Short Term Investments - Total":
        ("BALANCE_SHEET_FIELDS_LIST", 14),
    "Trade Accounts Payable & Accruals - Short-Term":
        ("BALANCE_SHEET_FIELDS_LIST", 15),
    "Accounts & Notes Receivable - Trade - Net":
        ("BALANCE_SHEET_FIELDS_LIST", 16),
    "Accrued Expenses":
        ("BALANCE_SHEET_FIELDS_LIST", 17),
    "Capitalized Leases - Current Portion":
        ("BALANCE_SHEET_FIELDS_LIST", 18),
    "Loans & Receivables - Net - Short-Term":
        ("BALANCE_SHEET_FIELDS_LIST", 19),
    "Income Taxes - Payable - Short-Term":
        ("BALANCE_SHEET_FIELDS_LIST", 20),
    "Deferred Revenue - Long-Term":
        ("BALANCE_SHEET_FIELDS_LIST", 21),
    "Goodwill - Net":
        ("BALANCE_SHEET_FIELDS_LIST", 22),
    "Investments - Total":
        ("BALANCE_SHEET_FIELDS_LIST", 23),
    "Investments - Long-Term":
        ("BALANCE_SHEET_FIELDS_LIST", 24),
    "Intangible Assets - excluding Goodwill - Net - Total":
        ("BALANCE_SHEET_FIELDS_LIST", 25),
    "Intangible Assets - Total - Net":
        ("BALANCE_SHEET_FIELDS_LIST", 26),
    "Inventories - Total":
        ("BALANCE_SHEET_FIELDS_LIST", 27),
    "Property Plant & Equipment - Net - Total":
        ("BALANCE_SHEET_FIELDS_LIST", 28),
    "Minority Interests/Non-Controlling Interests - Total":
        ("BALANCE_SHEET_FIELDS_LIST", 29),
    "Total Non-Current Assets":
        ("BALANCE_SHEET_FIELDS_LIST", 30),
    "Deferred Tax - Asset - Long-Term":
        ("BALANCE_SHEET_FIELDS_LIST", 31),
    "Deferred Tax Liabilities - Long-Term":
        ("BALANCE_SHEET_FIELDS_LIST", 32),
    "Total Non-Current Liabilities":
        ("BALANCE_SHEET_FIELDS_LIST", 33),
    "Other Assets - Total":
        ("BALANCE_SHEET_FIELDS_LIST", 34),
    "Other Current Assets - Total":
        ("BALANCE_SHEET_FIELDS_LIST", 35),
    "Other Current Liabilities - Total":
        ("BALANCE_SHEET_FIELDS_LIST", 36),
    "Other Liabilities - Total":
        ("BALANCE_SHEET_FIELDS_LIST", 37),
    "Other Non-Current Assets - Total":
        ("BALANCE_SHEET_FIELDS_LIST", 38),
    "Other Non-Current Liabilities - Total":
        ("BALANCE_SHEET_FIELDS_LIST", 39),
    "Other Payables - Total":
        ("BALANCE_SHEET_FIELDS_LIST", 40),
    "Receivables - Other - Total":
        ("BALANCE_SHEET_FIELDS_LIST", 41),
    "Equity - Other":
        ("BALANCE_SHEET_FIELDS_LIST", 42),
    "Prepaid Expenses - Total":
        ("BALANCE_SHEET_FIELDS_LIST", 43),
    "Short-Term Debt - Financial Sector - Total":
        ("BALANCE_SHEET_FIELDS_LIST", 44),
    "Short-Term Investments - Total":
        ("BALANCE_SHEET_FIELDS_LIST", 45),
    "Total Shareholders Equity":
        ("BALANCE_SHEET_FIELDS_LIST", 47),
    "Total Liabilities & Equity":
        ("BALANCE_SHEET_FIELDS_LIST", 48),
    "Accounts Payable":
        ("BALANCE_SHEET_FIELDS_LIST", 49),
    "Common Shares - Treasury - Total":
        ("BALANCE_SHEET_FIELDS_LIST", 50),

    # ── Cash Flow ─────────────────────────────────────────────────────────────
    # Source: CASH_FLOW_FIELDS_LIST
    "Non-GAAP Free Cash Flow - Company Reported":
        ("CASH_FLOW_FIELDS_LIST", 0),
    "Net Cash Flow from Operating Activities":
        ("CASH_FLOW_FIELDS_LIST", 1),
    "Common Stock Buyback - Net":
        ("CASH_FLOW_FIELDS_LIST", 2),
    "Accounts Payable - Increase/(Decrease) - Cash Flow":
        ("CASH_FLOW_FIELDS_LIST", 3),
    "Accounts Receivables - Decrease/(Increase) - Cash Flow":
        ("CASH_FLOW_FIELDS_LIST", 4),
    "Capital Expenditures - Net - Cash Flow":
        ("CASH_FLOW_FIELDS_LIST", 5),
    "Net Change in Cash - Total":
        ("CASH_FLOW_FIELDS_LIST", 6),
    "Foreign Exchange Effects - Cash Flow":
        ("CASH_FLOW_FIELDS_LIST", 7),
    "Dividends - Common - Cash Paid":
        ("CASH_FLOW_FIELDS_LIST", 8),
    "Stock - Common - Issued/Sold - Cash Flow":
        ("CASH_FLOW_FIELDS_LIST", 9),
    "Deferred Inc Taxes & Income Tax Credits - CF - to Reconcile":
        ("CASH_FLOW_FIELDS_LIST", 10),
    "Dividends Paid - Cash - Total - Cash Flow":
        ("CASH_FLOW_FIELDS_LIST", 11),
    "Interest Paid - Cash":
        ("CASH_FLOW_FIELDS_LIST", 12),
    "Inventories - Decrease/(Increase) - Cash Flow":
        ("CASH_FLOW_FIELDS_LIST", 13),
    "Investment Securities - Sold/Matured - Unclassified - CF":
        ("CASH_FLOW_FIELDS_LIST", 14),
    "Investment Securities - Purchased - Unclassified - Cash Flow":
        ("CASH_FLOW_FIELDS_LIST", 15),
    "Acquisition of Business - Cash Flow":
        ("CASH_FLOW_FIELDS_LIST", 16),
    "Net Cash Flow from Investing Activities":
        ("CASH_FLOW_FIELDS_LIST", 17),
    "Net Cash Flow from Financing Activities":
        ("CASH_FLOW_FIELDS_LIST", 18),
    "Stock - Common - Issuance/(Retirement) - Net - Cash Flow":
        ("CASH_FLOW_FIELDS_LIST", 19),
    "Debt - Issued - Long-Term & Short-Term - Cash Flow":
        ("CASH_FLOW_FIELDS_LIST", 20),
    "Profit/(Loss) - Starting Line - Cash Flow":
        ("CASH_FLOW_FIELDS_LIST", 21),
    "Income Taxes - Paid/(Reimbursed) - Cash Flow":
        ("CASH_FLOW_FIELDS_LIST", 22),
    "Debt - Issued - Long-Term - Cash Flow":
        ("CASH_FLOW_FIELDS_LIST", 23),
    "Debt - Issued - Short-Term - Cash Flow":
        ("CASH_FLOW_FIELDS_LIST", 24),
    "Stock - Common Preferred & Other - Issued/Sold - Cash Flow":
        ("CASH_FLOW_FIELDS_LIST", 25),
    "Other Financing Cash Flow - Increase/(Decrease)":
        ("CASH_FLOW_FIELDS_LIST", 26),
    "Other Investing Cash Flow - Decrease/(Increase)":
        ("CASH_FLOW_FIELDS_LIST", 27),
    "Other Non-Cash Items & adjustments - CF - to Reconcile":
        ("CASH_FLOW_FIELDS_LIST", 28),
    "Other Assets & Liabilities - Increase/(Decrease) - Net - CF":
        ("CASH_FLOW_FIELDS_LIST", 29),
    "Net Cash - Ending Balance":
        ("CASH_FLOW_FIELDS_LIST", 30),
    "Net Cash - Beginning Balance":
        ("CASH_FLOW_FIELDS_LIST", 31),
    "Dividends - Preferred - Cash Paid":
        ("CASH_FLOW_FIELDS_LIST", 32),
    "Stock - Preferred - Issued/Sold - Cash Flow":
        ("CASH_FLOW_FIELDS_LIST", 33),
    "Property Plant & Equipment - Purchased - Cash Flow":
        ("CASH_FLOW_FIELDS_LIST", 34),
    "Share Based Payments - Cash Flow - to Reconcile":
        ("CASH_FLOW_FIELDS_LIST", 35),
    "Working Capital - Increase/(Decrease) - Cash Flow":
        ("CASH_FLOW_FIELDS_LIST", 36),
    "Depreciation Depletion & Amortization - Cash Flow":
        ("CASH_FLOW_FIELDS_LIST", 37),
}
DATE_RANGE_PARAMETERS = frozenset({     # the TR field parameters set for each request, left out of the docs
    'EDate',
    'Frq',
    'SDate',
})
INTRO_TEXT = """
.. _lseg:

LSEG Workspace
==============

`LSEG Workspace <https://www.lseg.com/en/data-analytics/products/workspace>`_ (London Stock Exchange Group) is a
professional financial data platform providing access to real-time and historical market data, financial statements,
analytics, and news across global asset classes, offering integration exclusively to active subscribers who possess
a valid subscription and a registered App Key.

This library integrates LSEG through the
`LSEG Data Library for Python <https://developers.lseg.com/en/api-catalog/lseg-data-platform/lseg-data-library-for-python/documentation>`_
(``lseg-data`` package), which connects to the platform either through the LSEG Workspace
desktop application or directly through the LSEG Data Platform.

.. admonition:: Workspace must be running

   The LSEG Workspace desktop application must be open and running on the same machine
   as your Python code when using the Data Curator with this provider.
   If Workspace is closed, all data requests will fail.


LSEG Features
-------------

Market Data
~~~~~~~~~~~

Historical end-of-day time series for a wide range of global instruments, including equities
(stocks, ETFs), indexes, fixed income, foreign exchange, commodities, and funds.

Price fields available per instrument: Open, High, Low, Close, Volume, and VWAP.
Prices are provided in two variants: unadjusted and split-adjusted.
See the :ref:`lseg_m_columns` columns below for the exact TR tags corresponding to each variant.

Corporate Actions
~~~~~~~~~~~~~~~~~

- **Dividends**: ex-date, pay date, record date, declaration date, gross and adjusted amounts.
- **Splits**: ex-date, numerator and denominator of the split ratio.

Fundamentals
~~~~~~~~~~~~

Standardized quarterly financial statements for public companies:

- Income Statements
- Balance Sheets
- Cash Flow Statements

All fundamental TR fields use ``Period=FQ0``.
See the :ref:`lseg_f_columns` columns below for the exact TR tags.


.. _lseg_setup:

Setup
-----

**Requirements**: An active LSEG Workspace subscription.

**Step 1 - Generate your App Key**

The App Key is generated from inside LSEG Workspace:

1. Open the LSEG Workspace application.
2. In the search bar, type **App Key Generator** and open it.
3. In the **App Key Generator**, enter a display name for your application and click **Register New App**.
4. Select (at minimum) the first three API checkboxes to enable data access.
5. Copy the generated App Key.

.. note::

   The App Key Generator was previously called **App Creator** in earlier versions of
   LSEG Workspace / Eikon. The functionality is equivalent.

**Step 2 - Add the App Key to your** ``.env`` **file**

In your project's ``Config/.env`` file, add:

.. code-block:: ini

   KNDC_API_KEY_LSEG=your_app_key_here

**Step 3 - Keep Workspace open**

When running Data Curator with the LSEG provider, ensure the LSEG Workspace desktop
application is open and you are signed in before executing any data requests.
""".strip()
LABEL_PREFIX = 'lseg'
LEGEND_TEXT = """
Fields marked as *(calculated internally)* are filled by the Data Curator itself, instead of being read from a TR
field of their own.
""".strip()
LOGGER = sphinx.util.logging.getLogger(__name__)
LSEG_MOCKED_MODULE_NAMES = (
    'lseg',
    'lseg.data',
    'lseg.data.errors',
)
LSEG_MODULE_NAME = 'kaxanuk.data_curator.data_providers.lseg_workspace'
PROJECT_ROOT = (pathlib.Path(__file__).parent / '..' / '..').resolve()
LSEG_MODULE_PATH = PROJECT_ROOT / 'src' / 'kaxanuk' / 'data_curator' / 'data_providers' / 'lseg_workspace.py'
PAGE_PATH = pathlib.Path('data_providers') / 'lseg_workspace.rst'
TAG_HEADER = 'LSEG Field'


def build_column_tr_tags(lseg_class: type) -> dict[str, str | None]:
    """
    Return the simplified TR tag of each LSEG response column, read from the provider's *_FIELDS_LIST attributes.

    The TR tags come straight from the provider's lists, so any change to them is reflected in the docs.

    Parameters
    ----------
    lseg_class
        The LSEG Workspace data provider class

    Returns
    -------
    The TR tag of each column, or None for the columns the Data Curator calculates, keyed by the column name
    """
    column_tr_tags: dict[str, str | None] = {}
    for (column_name, position) in COLUMN_FIELDS_LIST_POSITIONS.items():
        if position is None:
            column_tr_tags[column_name] = None

            continue

        [fields_list_name, index] = position
        fields_list = getattr(
            lseg_class,
            fields_list_name,
            [],
        )
        if index >= len(fields_list):
            LOGGER.warning(
                "Index %d out of range for %s (len=%d); column %r will be shown as is.",
                index,
                fields_list_name,
                len(fields_list),
                column_name,
            )

            continue

        column_tr_tags[column_name] = simplify_tr_tag(fields_list[index])

    return column_tr_tags


def format_lseg_sources(
    sources: provider_columns.FieldSources,
    *,
    column_tr_tags: dict[str, str | None],
) -> list[str]:
    """
    Return the definition of a field, joining the TR tags of every LSEG column filling it.

    Parameters
    ----------
    sources
        The LSEG columns filling the field, keyed by the endpoint each of them comes from
    column_tr_tags
        The TR tag of each LSEG column, or None for the columns the Data Curator calculates

    Returns
    -------
    The reStructuredText of the definition, or no definition if no LSEG column fills the field
    """
    formatted_tags = {
        format_tr_tag(
            tag,
            column_tr_tags,
        )
        for mapping in sources.values()
        for tag in provider_columns.get_source_tags(mapping).tags
    }

    if not formatted_tags:
        return []

    sorted_tags = sorted(
        formatted_tags,
        key=_get_formatted_tag_sort_key,
    )

    return [
        ' | '.join(sorted_tags),
    ]


def format_tr_tag(
    column_name: str,
    column_tr_tags: dict[str, str | None],
) -> str:
    """
    Return the TR tag an LSEG column comes from, or the calculated marker if the Data Curator calculates it.

    Parameters
    ----------
    column_name
        The name of the LSEG response column
    column_tr_tags
        The TR tag of each LSEG column, or None for the columns the Data Curator calculates

    Returns
    -------
    The reStructuredText of the TR tag
    """
    if column_name not in column_tr_tags:
        LOGGER.warning("Column %r not in COLUMN_FIELDS_LIST_POSITIONS; showing it as is.", column_name)

        return f'``{column_name}``'

    tr_tag = column_tr_tags[column_name]

    if tr_tag is None:
        return CALCULATED_MARKER

    return f'``{tr_tag}``'


def generate_lseg_page(app: sphinx.application.Sphinx) -> None:
    """
    Write the LSEG Workspace data provider page, with a table of the columns of each data block LSEG supplies.

    Parameters
    ----------
    app
        The Sphinx application building the docs
    """
    lseg_module = load_lseg_module()
    if lseg_module is None:
        LOGGER.warning("lseg_workspace.rst will not be regenerated: module load failed.")

        return

    lseg_class = lseg_module.LsegWorkspace
    format_sources = functools.partial(
        format_lseg_sources,
        column_tr_tags=build_column_tr_tags(lseg_class),
    )
    column_tables_rst = provider_columns.build_column_tables_rst(
        lseg_class.get_data_block_endpoint_tag_map(),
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
    LOGGER.info("Generating lseg_workspace.rst at: %s", page_path)
    with page_path.open('w', encoding='utf-8') as page_file:
        page_file.write(
            '\n\n'.join(page_sections)
        )
        page_file.write('\n')


def load_lseg_module() -> types.ModuleType | None:
    """
    Load the LSEG Workspace data provider module from its source file, mocking the lseg-data package if missing.

    Returns
    -------
    The loaded module, or None if it couldn't be loaded
    """
    mocked_module_names = _setup_lseg_mocks()
    try:
        spec = importlib.util.spec_from_file_location(
            LSEG_MODULE_NAME,
            LSEG_MODULE_PATH,
        )
        if (
            spec is None
            or spec.loader is None
        ):
            return None

        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    except FileNotFoundError:
        LOGGER.error("Could not find file %s", LSEG_MODULE_PATH)

        return None
    except (
        AttributeError,
        ImportError,
        SyntaxError,
    ) as error:
        LOGGER.error("Error loading lseg_workspace.py: %s", error)

        return None
    finally:
        _teardown_lseg_mocks(mocked_module_names)

    LOGGER.info("Successfully loaded LSEG module: %s", module.__file__)

    return module


def setup(app: sphinx.application.Sphinx) -> dict[str, typing.Any]:
    """
    Register the generation of the LSEG Workspace page once the builder is ready.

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
        generate_lseg_page,
    )

    return {
        'parallel_read_safe': True,
        'parallel_write_safe': True,
        'version': '0.1',
    }


def simplify_tr_tag(template: str) -> str:
    """
    Return a TR field template without its date range parameters, keeping all its other parameters.

    For example:
    'TR.CLOSEPRICE(SDate={s},Frq=D,EDate={e},Adjusted=0)' -> 'TR.CLOSEPRICE(Adjusted=0)'
    'TR.CLOSEPRICE(SDate={s},Frq=D,EDate={e}).date'       -> 'TR.CLOSEPRICE.date'
    'TR.F.EBIT(Period=FQ0,SDate={s},EDate={e},Frq=FQ)'    -> 'TR.F.EBIT(Period=FQ0)'
    'TR.Volume(SDate={s},Frq=D,EDate={e})'                -> 'TR.Volume'

    Parameters
    ----------
    template
        The TR field template the provider requests

    Returns
    -------
    The TR field, with only the parameters that change its meaning
    """
    template_match = re.match(
        r'^(.+?)(\([^)]*\))(\.\w+)?$',
        template,
    )

    if template_match is None:
        return template

    [base, parameters_text, suffix] = template_match.groups()
    suffix_text = suffix or ''
    kept_parameters = [
        parameter.strip()
        for parameter in parameters_text[1:-1].split(',')
        if _is_kept_tr_parameter(parameter)
    ]

    if not kept_parameters:
        return f'{base}{suffix_text}'

    joined_parameters = ','.join(kept_parameters)

    return f'{base}({joined_parameters}){suffix_text}'


def _get_formatted_tag_sort_key(formatted_tag: str) -> tuple[bool, str]:
    """
    Return the key sorting the formatted TR tags of a field alphabetically, with the calculated marker last.

    Parameters
    ----------
    formatted_tag
        The formatted TR tag, or the calculated marker

    Returns
    -------
    The sort key
    """
    return (
        formatted_tag == CALCULATED_MARKER,
        formatted_tag,
    )


def _is_kept_tr_parameter(parameter: str) -> bool:
    """
    Return whether a TR field parameter changes the field's meaning, rather than setting the request's date range.

    Parameters
    ----------
    parameter
        The parameter, as written in the TR field template

    Returns
    -------
    Whether the docs show the parameter
    """
    stripped_parameter = parameter.strip()

    if not stripped_parameter:
        return False

    [parameter_name, *_] = stripped_parameter.split('=')

    return (
        '=' not in stripped_parameter
        or parameter_name.strip() not in DATE_RANGE_PARAMETERS
    )


def _setup_lseg_mocks() -> list[str]:
    """
    Stand in empty modules for the lseg-data package where it's not installed, so the provider module can be loaded.

    Returns
    -------
    The names of the modules mocked
    """
    mocked_module_names = []
    for module_name in LSEG_MOCKED_MODULE_NAMES:
        if module_name in sys.modules:
            continue

        mock_module = types.ModuleType(module_name)
        if module_name == 'lseg.data.errors':
            mock_module.LDError = type(  # type: ignore[attr-defined]
                'LDError',
                (Exception,),
                {},
            )

        sys.modules[module_name] = mock_module
        mocked_module_names.append(module_name)

    lseg_package = sys.modules['lseg']
    if not hasattr(lseg_package, 'data'):
        lseg_package.data = sys.modules['lseg.data']  # type: ignore[attr-defined]

    lseg_data_package = sys.modules['lseg.data']
    if not hasattr(lseg_data_package, 'errors'):
        lseg_data_package.errors = sys.modules['lseg.data.errors']  # type: ignore[attr-defined]

    return mocked_module_names


def _teardown_lseg_mocks(mocked_module_names: list[str]) -> None:
    """
    Remove the modules mocked for loading the provider module.

    Parameters
    ----------
    mocked_module_names
        The names of the modules mocked
    """
    for module_name in mocked_module_names:
        sys.modules.pop(
            module_name,
            None,
        )
