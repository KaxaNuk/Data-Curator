.. _component_integrator:

Component Integrator Workflow
=============================

In “component integrator” mode, you bypass the Excel-driven Zero-Coder interface and instead write a Python script that constructs a `Configuration` object, selects or implements data providers and output handlers, and invokes the core Data Curator functionality programmatically. This mode assumes you have Python programming experience and a Direct Setup (non-container) environment. Follow these steps to install the component library, create an entry script, and (if needed) implement custom data providers or data blocks.

Install the Data Curator Component Library
------------------------------------------

Use Pip to install the library from PyPI:

.. code-block:: bash

   pip install --upgrade kaxanuk.data_curator

This command installs `kaxanuk.data_curator` along with all its dependencies (e.g., `openpyxl`, `pandas`, `pyarrow`, etc.).

Create an Entry Script
~~~~~~~~~~~~~~~~~~~~~~

Create a new Python file (e.g., ``run_data_curator.py``) in your project directory. The script must:

- Import the `kaxanuk.data_curator` package.
- Construct a `Configuration` object (from ``kaxanuk.data_curator.entities``) that mirrors the settings you would normally set in ``data_curator_parameters.xlsx``.
- Instantiate one or more data provider classes (implementing ``DataProviderInterface``).
- Instantiate the output handler(s) you wish to use (e.g., CSV or Parquet).
- Call the `kaxanuk.data_curator.main(...)` function with the assembled arguments.

Below is a minimal example:

.. code-block:: python

   import datetime
   import logging

   import kaxanuk.data_curator
   from kaxanuk.data_curator.data_blocks.fundamentals import FundamentalsDataBlock
   from kaxanuk.data_curator.data_blocks.market_daily import MarketDailyDataBlock
   from kaxanuk.data_curator.data_providers import FinancialModelingPrep
   from kaxanuk.data_curator.entities import Configuration
   from kaxanuk.data_curator.output_handlers import ParquetOutput

   # 1. Build a Configuration object
   configuration = Configuration(
       start_date=datetime.date(2024, 1, 1),
       end_date=datetime.date(2024, 12, 31),
       period="quarterly",
       identifiers=("AAPL", "MSFT"),
       columns=("m_date", "m_close", "fis_revenues"),
   )

   # 2. Instantiate a data provider, which can supply several data blocks
   data_provider = FinancialModelingPrep(api_key="YOUR_FMP_API_KEY")

   # 3. Instantiate an output handler
   output_handler = ParquetOutput(output_base_dir="./Output")

   # 4. Call the main function, mapping each data block to its data provider
   kaxanuk.data_curator.main(
       configuration=configuration,
       data_block_providers={
           MarketDailyDataBlock: data_provider,
           FundamentalsDataBlock: data_provider,
       },
       output_handlers=[output_handler],
       custom_calculation_modules=None,     # or a list of imported Python modules
       logger_level=logging.INFO,
       logger_format="%(asctime)s %(levelname)s: %(message)s",
   )

Save the script and run it:

.. code-block:: bash

   python run_data_curator.py

Data Curator will execute according to the supplied `Configuration`, fetch data from the specified providers, apply any predefined or custom calculations, and write output files into the ``Output/`` directory.

Implement a Custom Data Provider
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

If you need to integrate a data source not supported out-of-the-box, create a class that implements the data provider interface. Your class must inherit from:

``kaxanuk.data_curator.data_providers.DataProviderInterface``

and return the data of each data block it supports (e.g., market data, fundamentals, dividends, splits, etc.) from ``get_data_block_data``.

Below is a skeleton example illustrating the required structure:

.. code-block:: python

   from kaxanuk.data_curator.data_blocks.base_data_block import BaseDataBlock
   from kaxanuk.data_curator.data_blocks.market_daily import MarketDailyDataBlock
   from kaxanuk.data_curator.data_providers import DataProviderInterface
   from kaxanuk.data_curator.entities import (
       BaseDataEntity,
       Configuration,
   )

   class MyCustomProvider(DataProviderInterface):
       """
       Example custom provider that fetches data from a hypothetical REST API.
       """

       def __init__(self, api_key: str):
           self.api_key = api_key
           # Initialize any HTTP clients, base URLs, etc.

       @classmethod
       def get_data_block_endpoint_tag_map(cls):
           """
           Map each data block this provider supplies to the tags of its endpoint fields (empty if unused).
           """
           return {
               MarketDailyDataBlock: {},
           }

       def get_data_block_data(
           self,
           *,
           main_identifier: str,
           data_block: type[BaseDataBlock],
           configuration: Configuration,
       ) -> BaseDataEntity:
           """
           Fetch the data block's data for main_identifier between configuration.start_date and end_date.
           Must return the data block's main entity (e.g., MarketData for MarketDailyDataBlock).
           """
           # 1. Build API request URL
           # 2. Issue request and parse JSON or CSV
           # 3. Construct the entities, which validate their own fields
           raise NotImplementedError

       def initialize(self, *, configuration: Configuration) -> None:
           """
           Run any setup logic before processing the identifiers, like bulk downloads.
           """

       def validate_api_key(self) -> bool | None:
           """
           Return whether the API key is valid, or None if the provider doesn't use API keys.
           """
           return None

   # Example usage in your entry script:
   # custom_provider = MyCustomProvider(api_key="YOUR_API_KEY")
   # kaxanuk.data_curator.main(..., data_block_providers={MarketDailyDataBlock: custom_provider}, ...)

Implement a Custom Data Block
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A “data block” in Data Curator packages a specific type of data (e.g., market data, dividends, fundamentals) with the entities holding it and the prefixes of its columns (e.g., ``m_``). If you want to customize a data block—such as adding metrics from a third-party API—you need to:

- Create its entity classes, as frozen dataclasses inheriting from ``kaxanuk.data_curator.entities.BaseDataEntity``.
- Create a new class inheriting from ``kaxanuk.data_curator.data_blocks.base_data_block.BaseDataBlock``.

The minimal steps are:

1. Declare the entities, whose row fields become columns under their prefix (e.g., ``m_short_interest``):

   .. code-block:: python

      import dataclasses
      import datetime
      import decimal

      from kaxanuk.data_curator import clock_sync_methods
      from kaxanuk.data_curator.data_blocks.base_data_block import BaseDataBlock
      from kaxanuk.data_curator.entities import BaseDataEntity, ClockSpec, MainIdentifier

      @dataclasses.dataclass(frozen=True, slots=True)
      class MyMarketDataRow(BaseDataEntity):
          date: datetime.date
          close: decimal.Decimal | None
          short_interest: decimal.Decimal | None

      @dataclasses.dataclass(frozen=True, slots=True)
      class MyMarketData(BaseDataEntity):
          main_identifier: MainIdentifier
          clock_spec: ClockSpec                # the time scale of the rows
          rows: dict[str, MyMarketDataRow]     # keyed by their 'YYYY-MM-DD' date

2. Declare the data block, mapping each column prefix to its entity, and choosing how its rows get synced to the master clock's:

   .. code-block:: python

      class MyMarketDailyDataBlock(BaseDataBlock):
          clock_downscale_method = clock_sync_methods.DownscaleMethods.group_by_calendar_period
          clock_spec_field = MyMarketData.clock_spec
          clock_sync_field = MyMarketDataRow.date
          clock_upscale_method = clock_sync_methods.UpscaleMethods.infill_from_period_end
          downscale_consolidation_methods = {
              MyMarketDataRow: clock_sync_methods.ConsolidationMethods.last,
          }
          grouping_identifier_field = MyMarketData.main_identifier
          main_entity = MyMarketData
          prefix_entity_map = {
              'm': MyMarketDataRow,
          }
          rows_field = MyMarketData.rows

   - ``rows_field`` and ``clock_spec_field`` are the main entity's fields holding the rows and their ``ClockSpec``, which has to be typed as ``ClockSpec``, without allowing ``None``.
   - ``clock_sync_field`` is the rows' date or datetime field, and the rows have to be keyed by its values in ISO format, e.g. ``'2024-01-30'`` for dates or ``'2024-01-30T09:30:00'`` for datetimes, as returned by their ``isoformat()`` method.
   - All of an identifier's dates and datetimes are in the local time of its exchange, without a time zone, so they can be compared across data blocks: a date starts at its local midnight, so on an intraday master clock a dividend's ex-dividend date takes effect from its day's first bar. Datetimes with a time zone or UTC offset get rejected, so convert them to the exchange's local time in the data provider.
   - Rows with periods of a day or longer can be labeled with any date inside their period, like a weekly bar labeled by its Friday, as their periods follow the calendar. Intraday rows, with ``SECOND``, ``MINUTE`` or ``HOUR`` periods, follow their trading sessions instead, so each row's period starts at its own timestamp and lasts its ``ClockSpec`` span, which requires labeling the rows by the start of their periods, e.g. ``'2024-01-30T09:30:00'`` for an hourly bar from 09:30 to 10:30. A session's last bar keeps its full span even when the session closes before it ends, so an event timestamped between the close and the end of that span still takes effect from that bar.

   - ``clock_upscale_method`` syncs the rows when they span at least as long as the master clock's: ``infill_from_period_end`` for data only known once its period ends, like this block's daily bars, ``infill_from_timestamp`` for data known from its timestamp onward, like financial statements, or ``match_same_period`` for data that only applies to its own period. Set it to ``None`` when the rows are instants, like the dates of dividends and splits, as instants never get upscaled.
   - ``clock_downscale_method`` syncs the rows when they span less time than the master clock's, consolidating the rows belonging to each master clock row with ``downscale_consolidation_methods``: ``group_by_calendar_period`` gives each row to the master clock row whose period contains it, dropping the rows between the master clock's periods, like weekend ticks, while ``group_by_next_period_end`` gives those rows to the next master clock row instead, like the dividend and split dates on non-trading days.
   - Each ``downscale_consolidation_methods`` key is either an entity, setting the method of all its fields and those of its extensions, or a field, overriding its entity's method. Every field needs a method, or defining the class raises a ``TypeError``. Use ``infill_last`` for the fields holding states that last until they change, like ratings, which fills the master clock rows without any rows of their own from the latest earlier one, starting from the rows before the master clock. Pair it with ``group_by_next_period_end``, as ``group_by_calendar_period`` would drop the changes between the master clock's periods.
   - The ``prefix_entity_map`` prefixes can't contain underscores, as column names get split at their first one, and the shortest prefix has to start all the other ones (e.g., ``f``, ``fbs`` and ``fcf``). The ``c`` prefix is reserved for calculated columns.

3. Return its ``main_entity`` from your provider's ``get_data_block_data``, add it to its ``get_data_block_endpoint_tag_map``, and pass it as a ``data_block_providers`` key to ``main``. The provider sets the rows' time scale in the entity's ``clock_spec``, e.g. ``ClockSpec(reference_period=ReferencePeriods.DAY, periods_per_row=1)`` for daily rows, or ``ClockSpec(reference_period=ReferencePeriods.DAY, periods_per_row=0)`` for rows that are instants dated without a time, like events, with ``ReferencePeriods`` imported from ``kaxanuk.data_curator``.

A data block shadows any built-in one sharing its prefixes, so this one replaces ``MarketDailyDataBlock`` for the whole run, while one with new prefixes (e.g., ``alt``) adds its columns alongside the built-in ones.

To add fields to a built-in data block instead, subclass it and map the prefix of the entity you're extending to its extension:

.. code-block:: python

   import dataclasses
   import decimal
   import typing

   from kaxanuk.data_curator import clock_sync_methods
   from kaxanuk.data_curator.data_blocks.market_daily import MarketDailyDataBlock, MarketDataDailyRow

   @dataclasses.dataclass(frozen=True, slots=True)
   class ExtendedMarketDataDailyRow(MarketDataDailyRow):
       short_interest: decimal.Decimal | None

   class ExtendedMarketDailyDataBlock(MarketDailyDataBlock):
       downscale_consolidation_methods: typing.ClassVar = {
           **MarketDailyDataBlock.downscale_consolidation_methods,
           ExtendedMarketDataDailyRow.short_interest: clock_sync_methods.ConsolidationMethods.last,
       }
       prefix_entity_map: typing.ClassVar = {
           'm': ExtendedMarketDataDailyRow,
       }

The extension then replaces the extended entity everywhere in the data block, so its rows keep the inherited columns (e.g., ``m_close``) and the main entity stays the same. The data provider toolkit also names the inherited fields' columns after the extension, as long as its methods receive the data block. Here the new field needs its own downscale consolidation method, as ``MarketDailyDataBlock`` lists one for each field, while an extension of an entity with a key of its own (e.g., ``FundamentalDataRowBalanceSheet``) gets the entity's method for its new fields.

Some columns hold values that show on another date than the one keying their rows, like the dividends paid on their payment dates, while their rows are keyed by their ex-dividend dates. Declare those columns in the data block's ``dated_value_fields``, mapping each column name, without its prefix, to a ``DatedValueField`` with the field holding its values, and the date or datetime field whose dates show them:

.. code-block:: python

   import dataclasses
   import datetime
   import decimal
   import typing

   from kaxanuk.data_curator import clock_sync_methods
   from kaxanuk.data_curator.data_blocks.base_data_block import BaseDataBlock, DatedValueField
   from kaxanuk.data_curator.entities import BaseDataEntity, ClockSpec, MainIdentifier

   @dataclasses.dataclass(frozen=True, slots=True)
   class EarningsRow(BaseDataEntity):
       period_end_date: datetime.date          # the end of the fiscal quarter the row describes
       report_date: datetime.date | None       # the date the earnings got reported
       eps: decimal.Decimal | None
       revenue: decimal.Decimal | None

   @dataclasses.dataclass(frozen=True, slots=True)
   class Earnings(BaseDataEntity):
       main_identifier: MainIdentifier
       clock_spec: ClockSpec
       rows: dict[str, EarningsRow]            # keyed by their 'YYYY-MM-DD' period end date

   class EarningsDataBlock(BaseDataBlock):
       clock_downscale_method = clock_sync_methods.DownscaleMethods.group_by_next_period_end
       clock_spec_field = Earnings.clock_spec
       clock_sync_field = EarningsRow.period_end_date
       clock_upscale_method = None
       dated_value_fields: typing.ClassVar = {
           'report_date_eps': DatedValueField(
               date_field=EarningsRow.report_date,
               value_field=EarningsRow.eps,
           ),
           'report_date_revenue': DatedValueField(
               date_field=EarningsRow.report_date,
               value_field=EarningsRow.revenue,
           ),
       }
       downscale_consolidation_methods: typing.ClassVar = {
           EarningsRow: clock_sync_methods.ConsolidationMethods.infill_last,
       }
       grouping_identifier_field = Earnings.main_identifier
       main_entity = Earnings
       prefix_entity_map: typing.ClassVar = {
           'e': EarningsRow,
       }
       rows_field = Earnings.rows

The block's columns are then ``e_report_date_eps`` and ``e_report_date_revenue``, each showing the earnings of a quarter from the day they got reported, which the ``infill_last`` consolidation method carries forward until the next report. The provider sets the rows' ``clock_spec`` to ``ClockSpec(reference_period=ReferencePeriods.DAY, periods_per_row=0)``, as the report dates are instants.

- A data block declaring ``dated_value_fields`` only exposes the columns it declares, so the other fields of its rows, like ``period_end_date``, don't get columns of their own, and it can only map a single prefix. The built-in ``DividendsDataBlock`` and ``SplitsDataBlock`` declare theirs the same way, naming each column after its date and value fields (e.g., ``d_payment_date_dividend``).
- The column names have to be lowercase identifiers, and both fields have to belong to the rows' entity, the one holding the ``clock_sync_field``, or to one of its parents. The date field has to be typed as a date or datetime, allowing ``None`` for the rows missing it, whose values then never show. Defining the class raises a ``TypeError`` otherwise.
- Each column's values get consolidated with the downscale consolidation method of its value field.

Every data block's ``get_column_fields()`` method returns all the columns it exposes, keyed by their full name, with the ``DatedValueField`` of each one. The columns of the data blocks without ``dated_value_fields`` are all their prefix entities' fields, dated by their ``clock_sync_field``, except for the fields holding other entities, like the statements of ``FundamentalDataRow``. The ``ColumnBuilder`` builds the columns from it, and the data provider pages list them from it too, alongside the tags each provider's ``get_data_block_endpoint_tag_map`` maps to their fields.

Choose the Master Clock
~~~~~~~~~~~~~~~~~~~~~~~

Every data block's rows get synced to a master clock, whose rows become the output rows. By default, the master clock is ``MarketDailyDataBlock``'s dates, or those of the data block replacing it by sharing its ``m`` prefix, so each output row is a trading day. To use another data block's rows instead, like those of an intraday market data block under its own prefix, pass it to ``main`` as ``master_clock_data_block``:

.. code-block:: python

   kaxanuk.data_curator.main(
       configuration=configuration,
       data_block_providers={
           MyMarketIntradayDataBlock: custom_provider,
           MarketDailyDataBlock: data_provider,
           DividendsDataBlock: data_provider,
       },
       output_handlers=[output_handler],
       master_clock_data_block=MyMarketIntradayDataBlock,
   )

Each output row is then one of the intraday bars, whose ``clock_spec`` the provider sets to their size, e.g. ``ClockSpec(reference_period=ReferencePeriods.MINUTE, periods_per_row=5)`` for 5-minute bars. The ``Configuration`` start and end dates stay dates, so the provider fetches the bars of every day in that range. The other data blocks' rows then get synced to the bars:

- A daily bar is only known once its day ends, so its columns appear from the next day's first bar.
- Dividend and split dates take effect from their day's first bar, which opens the session.
- Financial statements appear from the first bar of their filing date, even when they were filed after the session's close.

Keep in mind that:

- As all the output gets synced to the master clock, an identifier is skipped with a logged error when the master clock data block has no rows for it, or when any of them has no usable data. Those are the rows that are ``None``, unless the data block overrides ``is_emptied_row``, like ``FundamentalsDataBlock``, whose rows without an income statement have no usable data either.
- The built-in calculations assume daily rows: their windows count rows, like the 21 rows of ``c_simple_moving_average_21d_close_dividend_and_split_adjusted``, and the annualized ones assume 252 rows per year, so their results mean something else on intraday bars, unlike those of your own custom calculations.
- ``InMemoryOutput.export_dataframe`` takes the name of the column to index the rows by, which needs to be the master clock's column, e.g. ``export_dataframe('mi_timestamp')`` for a data block with the ``mi`` prefix whose clock sync field is ``timestamp``.
- In markets trading overnight, the local times repeat during the hour when the clocks go back at the end of daylight saving time, which the master clock rejects, as its timestamps need to be strictly increasing.

Troubleshooting & Tips
~~~~~~~~~~~~~~~~~~~~~~

- **Missing Methods in Your Custom Provider?**
  Ensure your class inherits from `DataProviderInterface` and that you have implemented all abstract methods. A missing method will cause a runtime error.
- **Entity Validation Errors?**
  The built-in entities validate their fields on creation, so check your provider fills them with the expected types (e.g., ``datetime.date`` dates, ``decimal.Decimal`` prices). Custom entities only validate what their own ``__post_init__`` checks.
- **Logger Configuration**
  By default, `main(...)` uses simple logging to stderr. To write logs to a file, pass `logger_file="path/to/logfile.log"` and adjust `logger_format`.
- **Custom Modules**
  To include additional Python modules for custom calculations, pass a list of the imported modules to the `custom_calculation_modules` parameter in `main(...)`. Those modules must export functions prefixed with `c_`.
- **Runtime Dependencies**
  If your custom provider or block uses external libraries (e.g., `requests`, `numpy`), confirm they are installed in your environment before running the entry script.

Next Steps
~~~~~~~~~~

- **Explore Built-in Examples**
  Review the Excel entry script template ``templates/data_curator/__main__.py`` in the GitHub repository for patterns you can adapt.
- **Version Control**
  Commit your entry script, any custom provider/block modules, and a minimal requirements file (e.g., ``requirements.txt``) to track your integration logic.
- **Automated Testing**
  Write unit tests for your custom provider and block classes (e.g., using `pytest`) to ensure they return correctly populated entities even when data is missing or malformed.
- **Deploy in a Container**
  If you later decide to use a containerized workflow, mount your project directory to `/app` with your entry script saved as `__main__.py`, which the container runs on each start, importing your custom modules from it.

See also
--------

- :ref:`Zero-Coder Workflow <zero_coder>` for end-user installation and usage.
- :ref:`Custom Calculator Workflow <custom_calculator>` for adding Python-based features.
- :ref:`Developer/Tester Workflow <developer_tester>` for contributing code and running tests.
