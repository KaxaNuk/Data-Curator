"""
Financial Modeling Prep data provider.

Reads the end of day prices, financial statements, dividends and splits of the Financial Modeling Prep stable API,
through `FinancialModelingPrepClient`, which the provider keeps in a class variable so it can be replaced.

Behaviours of the API the client and provider rely on:

* Unknown symbols are answered with an empty list and a 200 status, not with an error.
* Free plans answer any ``limit`` above 5 with a 402 status, the same status with which every plan answers a symbol
  it doesn't cover, so the two are told apart by their body text.
* Without ``limit``, the statements endpoints return only their latest 5 records.
* Invalid parameter values, like an unknown ``period``, are silently ignored rather than reported.
"""

import datetime
import enum
import functools
import http
import json
import logging
import re
import typing
import urllib.parse

import pyarrow
import pyarrow.compute

from kaxanuk.data_curator.data_blocks.dividends import DividendsDataBlock
from kaxanuk.data_curator.data_blocks.fundamentals import FundamentalsDataBlock
from kaxanuk.data_curator.data_blocks.market_daily import MarketDailyDataBlock
from kaxanuk.data_curator.data_blocks.splits import SplitsDataBlock
from kaxanuk.data_curator.entities import (
    ClockSpec,
    Configuration,
    DividendData,
    DividendDataRow,
    FundamentalData,
    FundamentalDataRow,
    FundamentalDataRowBalanceSheet,
    FundamentalDataRowCashFlow,
    FundamentalDataRowIncomeStatement,
    MarketData,
    MarketDataDailyRow,
    MarketInstrumentIdentifier,
    SplitData,
    SplitDataRow,
    MainIdentifier,
)
from kaxanuk.data_curator.exceptions import (
    DataProviderAuthenticationError,
    DataProviderFatalError,
    DataProviderMissingKeyError,
    DataProviderMultiEndpointCommonDataOrderError,
    DataProviderMultiEndpointCommonDataDiscrepancyError,
    DataProviderMultiEndpointDuplicateKeysError,
    DataProviderMultiEndpointNullColumnsError,
    DataProviderPaymentError,
    DataProviderToolkitDataError,
    DataProviderToolkitNoDataError,
    IdentifierNotFoundError,
    IdentifierUnprocessableDataError,
)
from kaxanuk.data_curator.data_providers.data_provider_interface import DataProviderInterface
from kaxanuk.data_curator.modules.data_column import ReferencePeriods
from kaxanuk.data_curator.services.data_provider_toolkit import (
    DataBlockEndpointTagMap,
    DataProviderFieldPreprocessors,
    DataProviderToolkit,
    Endpoint,
    EndpointFieldMap,
    PreprocessedFieldMapping,
    ProcessedEndpointTables,
)
from kaxanuk.data_curator.services.http_client import (
    HttpClient,
    HttpErrorRule,
    HttpResponse,
    HttpRetryPolicy,
)


type JsonRecord = dict[str, typing.Any]


class FinancialModelingPrepRecordLimitError(DataProviderPaymentError):
    """
    Raised when the account's plan doesn't allow asking for as many records as the ``limit`` parameter does.

    Free plans answer any ``limit`` above 5 with this HTTP 402 error.
    """


class FinancialModelingPrepClient:
    """
    Client for the Financial Modeling Prep stable API: authentication, response checks and the plan's record limit.

    It returns the records as the API sends them; validating and packaging them is the provider's job.

    Parameters
    ----------
    api_key
        The Financial Modeling Prep API key
    """

    # sent as a header rather than a query parameter, so the key stays out of the URLs
    API_KEY_HEADER = 'apikey'
    # the key the API's error messages come under, when it sends them as JSON
    ERROR_MESSAGE_KEY = 'Error Message'

    # Paid plans accept any `limit`, and free plans at most 5. Paid accounts ask for more records than any
    # endpoint holds for a single symbol, as the statements endpoints return only 5 unless asked for more.
    # @todo: add logic to determine the number of statements to retrieve based on the initial date
    MAX_RECORDS = 1000
    FREE_PLAN_MAX_RECORDS = 5

    REQUEST_TIMEOUT_SECONDS = 60.0
    RETRY_POLICY: typing.Final = HttpRetryPolicy(
        wait_seconds=(1.0, 5.0, 15.0, 30.0, 60.0),
        max_wait_seconds=60.0,
        # long enough for a rate limit counted per minute to reset
        rate_limit_wait_seconds=(15.0, 30.0, 60.0, 60.0, 60.0),
        max_rate_limit_wait_seconds=120.0,
        jitter_seconds=1.0,
    )
    # a too high `limit` is answered with the same 402 status as a symbol the plan doesn't cover
    ERROR_RULES: typing.Final = (
        HttpErrorRule(
            status_codes=frozenset({http.HTTPStatus.PAYMENT_REQUIRED}),
            error_class=FinancialModelingPrepRecordLimitError,
            body_pattern=re.compile(r"values for 'limit' must be"),
        ),
    )

    # the HTTP client every request goes through; a class variable so tests can replace it in a subclass
    _http_client_class: type[HttpClient] = HttpClient

    def __init__(
        self,
        *,
        api_key: str,
    ):
        self._api_key = api_key
        # lowered to the free plan's for the rest of the run the first time the plan refuses it
        self._records_limit = self.MAX_RECORDS
        self._http_client = self._http_client_class(
            retry_policy=self.RETRY_POLICY,
            error_rules=self.ERROR_RULES,
            error_message_reader=self._read_error_message,
            timeout_seconds=self.REQUEST_TIMEOUT_SECONDS,
        )

    def fetch_daily_price_records(
        self,
        endpoint_url: str,
        *,
        symbol: str,
        start_date: datetime.date,
        end_date: datetime.date,
    ) -> list[JsonRecord]:
        """
        Request the daily prices of a symbol between two dates, newest first.

        Parameters
        ----------
        endpoint_url
            The URL of one of the ``historical-price-eod`` endpoints
        symbol
            The symbol whose prices to request
        start_date
            The first date to request
        end_date
            The last date to request

        Returns
        -------
        The price records, as the API sends them
        """
        # @todo: Each price endpoint answers with at most the newest 5000 rows of the range asked for, silently
        #   dropping the older ones, and sends no pagination headers. To be fixed on its own branch, here, so the
        #   provider keeps asking for its whole range at once: while a page holds at least 5000 rows (a
        #   MAX_DAILY_PRICE_ROWS_PER_RESPONSE constant), request the same range again with `to` set to the day
        #   before the page's oldest date, stopping at the first shorter page. Check every page is in strictly
        #   descending date order and entirely older than the previous one, raising a non-retryable error
        #   otherwise, and cap the number of pages to rule out endless loops.

        return self.fetch_records(
            endpoint_url,
            {
                'symbol': symbol,
                'from': start_date.isoformat(),
                'to': end_date.isoformat(),
            },
        )

    def fetch_limited_records(
        self,
        endpoint_url: str,
        params: dict[str, str],
    ) -> list[JsonRecord]:
        """
        Request an endpoint that caps its records with ``limit``, asking for as many as the account's plan allows.

        The first time the plan refuses `MAX_RECORDS`, the account is taken as a free one, and this and every later
        request asks for `FREE_PLAN_MAX_RECORDS` instead.

        Parameters
        ----------
        endpoint_url
            The URL of the endpoint
        params
            The query parameters, without ``limit``

        Returns
        -------
        The records, as the API sends them

        Raises
        ------
        FinancialModelingPrepRecordLimitError
            When the plan refuses even `FREE_PLAN_MAX_RECORDS`
        """
        try:

            return self.fetch_records(
                endpoint_url,
                {
                    **params,
                    'limit': str(self._records_limit),
                },
            )
        except FinancialModelingPrepRecordLimitError:
            if self._records_limit <= self.FREE_PLAN_MAX_RECORDS:

                raise   # not even the free plan's limit was accepted

        self._records_limit = self.FREE_PLAN_MAX_RECORDS
        msg = " ".join([
            "Financial Modeling Prep free plan detected: the fundamental, dividend and split data of each identifier",
            f"are limited to its latest {self.FREE_PLAN_MAX_RECORDS} records",
        ])
        logging.getLogger(__name__).warning(msg)

        return self.fetch_records(
            endpoint_url,
            {
                **params,
                'limit': str(self._records_limit),
            },
        )

    def fetch_records(
        self,
        endpoint_url: str,
        params: dict[str, str],
    ) -> list[JsonRecord]:
        """
        Request an endpoint once, and return the records it answers with.

        Parameters
        ----------
        endpoint_url
            The URL of the endpoint
        params
            The query parameters

        Returns
        -------
        The records, as the API sends them

        Raises
        ------
        DataProviderApiError
            The subclass the request failed with
        DataProviderFatalError
            When the response is not a JSON list of records
        """
        request_label = f"Financial Modeling Prep endpoint {urllib.parse.urlsplit(endpoint_url).path}"
        response = self._http_client.get(
            HttpClient.build_url(
                endpoint_url,
                params,
            ),
            request_label=request_label,
            headers={
                self.API_KEY_HEADER: self._api_key,
            },
        )

        try:
            records = json.loads(response.text)
        except json.JSONDecodeError as error:
            msg = f"{request_label} returned a response that is not valid JSON: {error}"

            raise DataProviderFatalError(response.status, msg) from error

        if (
            isinstance(records, dict)
            and self.ERROR_MESSAGE_KEY in records
        ):
            # the API sends its errors with an error status, but in case one comes with a successful one
            msg = f"{request_label}: {records[self.ERROR_MESSAGE_KEY]}"

            raise DataProviderFatalError(response.status, msg)

        if (
            not isinstance(records, list)
            or not all(
                isinstance(record, dict)
                for record in records
            )
        ):
            msg = f"{request_label} returned a response that is not a list of records"

            raise DataProviderFatalError(response.status, msg)

        return records

    @classmethod
    def _read_error_message(
        cls,
        response: HttpResponse,
    ) -> str:
        """
        Return the error message of a failed response, which the API sends as JSON or as plain text.

        Parameters
        ----------
        response
            The failed response

        Returns
        -------
        The message under the JSON error message key, or the body's text otherwise
        """
        try:
            payload = json.loads(response.text)
        except json.JSONDecodeError:
            # some errors come as plain text, despite their JSON content type
            payload = None

        if (
            isinstance(payload, dict)
            and isinstance(payload.get(cls.ERROR_MESSAGE_KEY), str)
        ):

            return payload[cls.ERROR_MESSAGE_KEY]

        return HttpClient.read_error_body_text(response)


class FinancialModelingPrep(
    DataProviderInterface,      # this is the interface all data providers have to implement
):
    """
    Financial Modeling Prep data provider.

    Parameters
    ----------
    api_key
        The api key for connecting to the provider
    """

    # the client every request goes through; a class variable so tests can replace it in a subclass
    _financial_modeling_prep_client: type[FinancialModelingPrepClient] = FinancialModelingPrepClient

    CONNECTION_VALIDATION_TICKER = 'AAPL'   # will be used to validate we can connect
    FILING_DATE_FIELD_NAME = "filing_date"
    PERIOD_END_DATE_PROVIDER_FIELD_NAME = 'date'

    class Endpoints(enum.StrEnum):
        BALANCE_SHEET_STATEMENT = 'https://financialmodelingprep.com/stable/balance-sheet-statement'
        CASH_FLOW_STATEMENT = 'https://financialmodelingprep.com/stable/cash-flow-statement'
        INCOME_STATEMENT = 'https://financialmodelingprep.com/stable/income-statement'
        MARKET_DATA_DAILY_UNADJUSTED = (
            'https://financialmodelingprep.com/stable/historical-price-eod/non-split-adjusted'
        )
        MARKET_DATA_DAILY_SPLIT_ADJUSTED = (
            'https://financialmodelingprep.com/stable/historical-price-eod/full'
        )
        MARKET_DATA_DAILY_DIVIDEND_AND_SPLIT_ADJUSTED = (
            'https://financialmodelingprep.com/stable/historical-price-eod/dividend-adjusted'
        )
        SEARCH_TICKER = 'https://financialmodelingprep.com/stable/search-symbol'
        STOCK_DIVIDEND = 'https://financialmodelingprep.com/stable/dividends'
        STOCK_SPLIT = 'https://financialmodelingprep.com/stable/splits'

    _dividend_data_endpoint_map: typing.Final[EndpointFieldMap] = {
        Endpoints.STOCK_DIVIDEND: {
            DividendDataRow.declaration_date: 'declarationDate',
            DividendDataRow.ex_dividend_date: PreprocessedFieldMapping(   # compensate pyarrow casting issues
                ['date'],
                [DataProviderFieldPreprocessors.cast_datetime_to_date]
            ),
            DividendDataRow.record_date: 'recordDate',
            DividendDataRow.payment_date: 'paymentDate',
            DividendDataRow.dividend: 'dividend',
            DividendDataRow.dividend_split_adjusted: 'adjDividend',
        },
    }

    _fundamental_data_endpoint_map : typing.Final[EndpointFieldMap] = {
        Endpoints.BALANCE_SHEET_STATEMENT: {
            FundamentalDataRow.accepted_date: 'acceptedDate',
            FundamentalDataRow.filing_date: PreprocessedFieldMapping(   # compensate pyarrow casting issues
                ['filingDate'],
                [DataProviderFieldPreprocessors.cast_datetime_to_date]
            ),
            FundamentalDataRow.fiscal_period: 'period',
            FundamentalDataRow.fiscal_year: 'fiscalYear',
            FundamentalDataRow.period_end_date: PreprocessedFieldMapping(   # compensate pyarrow casting issues
                ['date'],
                [DataProviderFieldPreprocessors.cast_datetime_to_date]
            ),
            FundamentalDataRow.reported_currency: 'reportedCurrency',
            FundamentalDataRowBalanceSheet.accumulated_other_comprehensive_income_after_tax:
                'accumulatedOtherComprehensiveIncomeLoss',
            FundamentalDataRowBalanceSheet.additional_paid_in_capital: 'additionalPaidInCapital',
            FundamentalDataRowBalanceSheet.assets: 'totalAssets',
            FundamentalDataRowBalanceSheet.capital_lease_obligations: 'capitalLeaseObligations',
            FundamentalDataRowBalanceSheet.cash_and_cash_equivalents: 'cashAndCashEquivalents',
            FundamentalDataRowBalanceSheet.cash_and_shortterm_investments: 'cashAndShortTermInvestments',
            FundamentalDataRowBalanceSheet.common_stock_value: 'commonStock',
            FundamentalDataRowBalanceSheet.current_accounts_payable: 'accountPayables',
            FundamentalDataRowBalanceSheet.current_accounts_receivable_after_doubtful_accounts: 'accountsReceivables',
            FundamentalDataRowBalanceSheet.current_accrued_expenses: 'accruedExpenses',
            FundamentalDataRowBalanceSheet.current_assets: 'totalCurrentAssets',
            FundamentalDataRowBalanceSheet.current_capital_lease_obligations: 'capitalLeaseObligationsCurrent',
            FundamentalDataRowBalanceSheet.current_liabilities: 'totalCurrentLiabilities',
            FundamentalDataRowBalanceSheet.current_net_receivables: 'netReceivables',
            FundamentalDataRowBalanceSheet.current_tax_payables: 'taxPayables',
            FundamentalDataRowBalanceSheet.deferred_revenue: 'deferredRevenue',
            FundamentalDataRowBalanceSheet.goodwill: 'goodwill',
            FundamentalDataRowBalanceSheet.investments: 'totalInvestments',
            FundamentalDataRowBalanceSheet.liabilities: 'totalLiabilities',
            FundamentalDataRowBalanceSheet.longterm_debt: 'longTermDebt',
            FundamentalDataRowBalanceSheet.longterm_investments: 'longTermInvestments',
            FundamentalDataRowBalanceSheet.net_debt: 'netDebt',
            FundamentalDataRowBalanceSheet.net_intangible_assets_excluding_goodwill: 'intangibleAssets',
            FundamentalDataRowBalanceSheet.net_intangible_assets_including_goodwill: 'goodwillAndIntangibleAssets',
            FundamentalDataRowBalanceSheet.net_inventory: 'inventory',
            FundamentalDataRowBalanceSheet.net_property_plant_and_equipment: 'propertyPlantEquipmentNet',
            FundamentalDataRowBalanceSheet.noncontrolling_interest: 'minorityInterest',
            FundamentalDataRowBalanceSheet.noncurrent_assets: 'totalNonCurrentAssets',
            FundamentalDataRowBalanceSheet.noncurrent_capital_lease_obligations: 'capitalLeaseObligationsNonCurrent',
            FundamentalDataRowBalanceSheet.noncurrent_deferred_revenue: 'deferredRevenueNonCurrent',
            FundamentalDataRowBalanceSheet.noncurrent_deferred_tax_assets: 'taxAssets',
            FundamentalDataRowBalanceSheet.noncurrent_deferred_tax_liabilities: 'deferredTaxLiabilitiesNonCurrent',
            FundamentalDataRowBalanceSheet.noncurrent_liabilities: 'totalNonCurrentLiabilities',
            FundamentalDataRowBalanceSheet.other_assets: 'otherAssets',
            FundamentalDataRowBalanceSheet.other_current_assets: 'otherCurrentAssets',
            FundamentalDataRowBalanceSheet.other_current_liabilities: 'otherCurrentLiabilities',
            FundamentalDataRowBalanceSheet.other_liabilities: 'otherLiabilities',
            FundamentalDataRowBalanceSheet.other_noncurrent_assets: 'otherNonCurrentAssets',
            FundamentalDataRowBalanceSheet.other_noncurrent_liabilities: 'otherNonCurrentLiabilities',
            FundamentalDataRowBalanceSheet.other_payables: 'otherPayables',
            FundamentalDataRowBalanceSheet.other_receivables: 'otherReceivables',
            FundamentalDataRowBalanceSheet.other_stockholder_equity: 'otherTotalStockholdersEquity',
            FundamentalDataRowBalanceSheet.preferred_stock_value: 'preferredStock',
            FundamentalDataRowBalanceSheet.prepaid_expenses: 'prepaids',
            FundamentalDataRowBalanceSheet.retained_earnings: 'retainedEarnings',
            FundamentalDataRowBalanceSheet.shortterm_debt: 'shortTermDebt',
            FundamentalDataRowBalanceSheet.shortterm_investments: 'shortTermInvestments',
            FundamentalDataRowBalanceSheet.stockholder_equity: 'totalStockholdersEquity',
            FundamentalDataRowBalanceSheet.total_debt_including_capital_lease_obligations: 'totalDebt',
            FundamentalDataRowBalanceSheet.total_equity_including_noncontrolling_interest: 'totalEquity',
            FundamentalDataRowBalanceSheet.total_liabilities_and_equity: 'totalLiabilitiesAndTotalEquity',
            FundamentalDataRowBalanceSheet.total_payables_current_and_noncurrent: 'totalPayables',
            FundamentalDataRowBalanceSheet.treasury_stock_value: 'treasuryStock',
        },
        Endpoints.CASH_FLOW_STATEMENT: {
            FundamentalDataRow.accepted_date: 'acceptedDate',
            FundamentalDataRow.filing_date: PreprocessedFieldMapping(   # compensate pyarrow casting issues
                ['filingDate'],
                [DataProviderFieldPreprocessors.cast_datetime_to_date]
            ),
            FundamentalDataRow.fiscal_period: 'period',
            FundamentalDataRow.fiscal_year: 'fiscalYear',
            FundamentalDataRow.period_end_date: PreprocessedFieldMapping(   # compensate pyarrow casting issues
                ['date'],
                [DataProviderFieldPreprocessors.cast_datetime_to_date]
            ),
            FundamentalDataRow.reported_currency: 'reportedCurrency',
            FundamentalDataRowCashFlow.accounts_payable_change: 'accountsPayables',
            FundamentalDataRowCashFlow.accounts_receivable_change: 'accountsReceivables',
            FundamentalDataRowCashFlow.capital_expenditure: 'capitalExpenditure',
            FundamentalDataRowCashFlow.cash_and_cash_equivalents_change: 'netChangeInCash',
            FundamentalDataRowCashFlow.cash_exchange_rate_effect: 'effectOfForexChangesOnCash',
            FundamentalDataRowCashFlow.common_stock_dividend_payments: 'commonDividendsPaid',
            FundamentalDataRowCashFlow.common_stock_issuance_proceeds: 'commonStockIssuance',
            FundamentalDataRowCashFlow.common_stock_repurchase: 'commonStockRepurchased',
            FundamentalDataRowCashFlow.deferred_income_tax: 'deferredIncomeTax',
            FundamentalDataRowCashFlow.depreciation_and_amortization: 'depreciationAndAmortization',
            FundamentalDataRowCashFlow.dividend_payments: 'netDividendsPaid',
            FundamentalDataRowCashFlow.free_cash_flow: 'freeCashFlow',
            FundamentalDataRowCashFlow.interest_payments: 'interestPaid',
            FundamentalDataRowCashFlow.inventory_change: 'inventory',
            FundamentalDataRowCashFlow.investment_sales_maturities_and_collections_proceeds:
                'salesMaturitiesOfInvestments',
            FundamentalDataRowCashFlow.investments_purchase: 'purchasesOfInvestments',
            FundamentalDataRowCashFlow.net_business_acquisition_payments: 'acquisitionsNet',
            FundamentalDataRowCashFlow.net_cash_from_operating_activities: 'netCashProvidedByOperatingActivities',
            FundamentalDataRowCashFlow.net_cash_from_investing_activities: 'netCashProvidedByInvestingActivities',
            FundamentalDataRowCashFlow.net_cash_from_financing_activities: 'netCashProvidedByFinancingActivities',
            FundamentalDataRowCashFlow.net_common_stock_issuance_proceeds: 'netCommonStockIssuance',
            FundamentalDataRowCashFlow.net_debt_issuance_proceeds: 'netDebtIssuance',
            FundamentalDataRowCashFlow.net_income: 'netIncome',
            FundamentalDataRowCashFlow.net_income_tax_payments: 'incomeTaxesPaid',
            FundamentalDataRowCashFlow.net_longterm_debt_issuance_proceeds: 'longTermNetDebtIssuance',
            FundamentalDataRowCashFlow.net_shortterm_debt_issuance_proceeds: 'shortTermNetDebtIssuance',
            FundamentalDataRowCashFlow.net_stock_issuance_proceeds: 'netStockIssuance',
            FundamentalDataRowCashFlow.other_financing_activities: 'otherFinancingActivities',
            FundamentalDataRowCashFlow.other_investing_activities: 'otherInvestingActivities',
            FundamentalDataRowCashFlow.other_noncash_items: 'otherNonCashItems',
            FundamentalDataRowCashFlow.other_working_capital: 'otherWorkingCapital',
            FundamentalDataRowCashFlow.period_end_cash: 'cashAtEndOfPeriod',
            FundamentalDataRowCashFlow.period_start_cash: 'cashAtBeginningOfPeriod',
            FundamentalDataRowCashFlow.preferred_stock_dividend_payments: 'preferredDividendsPaid',
            FundamentalDataRowCashFlow.preferred_stock_issuance_proceeds: 'netPreferredStockIssuance',
            FundamentalDataRowCashFlow.property_plant_and_equipment_purchase: 'investmentsInPropertyPlantAndEquipment',
            FundamentalDataRowCashFlow.stock_based_compensation: 'stockBasedCompensation',
            FundamentalDataRowCashFlow.working_capital_change: 'changeInWorkingCapital',
        },
        Endpoints.INCOME_STATEMENT: {
            FundamentalDataRow.accepted_date: 'acceptedDate',
            FundamentalDataRow.filing_date: PreprocessedFieldMapping(   # compensate pyarrow casting issues
                ['filingDate'],
                [DataProviderFieldPreprocessors.cast_datetime_to_date]
            ),
            FundamentalDataRow.fiscal_period: 'period',
            FundamentalDataRow.fiscal_year: 'fiscalYear',
            FundamentalDataRow.period_end_date: PreprocessedFieldMapping(   # compensate pyarrow casting issues
                ['date'],
                [DataProviderFieldPreprocessors.cast_datetime_to_date]
            ),
            FundamentalDataRow.reported_currency: 'reportedCurrency',
            FundamentalDataRowIncomeStatement.basic_earnings_per_share: 'eps',
            FundamentalDataRowIncomeStatement.basic_net_income_available_to_common_stockholders: 'bottomLineNetIncome',
            FundamentalDataRowIncomeStatement.continuing_operations_income_after_tax:
                'netIncomeFromContinuingOperations',
            FundamentalDataRowIncomeStatement.costs_and_expenses: 'costAndExpenses',
            FundamentalDataRowIncomeStatement.cost_of_revenue: 'costOfRevenue',
            FundamentalDataRowIncomeStatement.depreciation_and_amortization: 'depreciationAndAmortization',
            FundamentalDataRowIncomeStatement.diluted_earnings_per_share: 'epsDiluted',
            FundamentalDataRowIncomeStatement.discontinued_operations_income_after_tax:
                'netIncomeFromDiscontinuedOperations',
            FundamentalDataRowIncomeStatement.earnings_before_interest_and_tax: 'ebit',
            FundamentalDataRowIncomeStatement.earnings_before_interest_tax_depreciation_and_amortization: 'ebitda',
            FundamentalDataRowIncomeStatement.general_and_administrative_expense: 'generalAndAdministrativeExpenses',
            FundamentalDataRowIncomeStatement.gross_profit: 'grossProfit',
            FundamentalDataRowIncomeStatement.income_before_tax: 'incomeBeforeTax',
            FundamentalDataRowIncomeStatement.income_tax_expense: 'incomeTaxExpense',
            FundamentalDataRowIncomeStatement.interest_expense: 'interestExpense',
            FundamentalDataRowIncomeStatement.interest_income: 'interestIncome',
            FundamentalDataRowIncomeStatement.net_income: 'netIncome',
            FundamentalDataRowIncomeStatement.net_income_deductions: 'netIncomeDeductions',
            FundamentalDataRowIncomeStatement.net_interest_income: 'netInterestIncome',
            FundamentalDataRowIncomeStatement.net_total_other_income: 'totalOtherIncomeExpensesNet',
            FundamentalDataRowIncomeStatement.nonoperating_income_excluding_interest:
                'nonOperatingIncomeExcludingInterest',
            FundamentalDataRowIncomeStatement.operating_expenses: 'operatingExpenses',
            FundamentalDataRowIncomeStatement.operating_income: 'operatingIncome',
            FundamentalDataRowIncomeStatement.other_expenses: 'otherExpenses',
            FundamentalDataRowIncomeStatement.other_net_income_adjustments: 'otherAdjustmentsToNetIncome',
            FundamentalDataRowIncomeStatement.research_and_development_expense: 'researchAndDevelopmentExpenses',
            FundamentalDataRowIncomeStatement.revenues: 'revenue',
            FundamentalDataRowIncomeStatement.selling_and_marketing_expense: 'sellingAndMarketingExpenses',
            FundamentalDataRowIncomeStatement.selling_general_and_administrative_expense:
                'sellingGeneralAndAdministrativeExpenses',
            FundamentalDataRowIncomeStatement.weighted_average_basic_shares_outstanding: 'weightedAverageShsOut',
            FundamentalDataRowIncomeStatement.weighted_average_diluted_shares_outstanding: 'weightedAverageShsOutDil',
        },
    }

    _market_data_endpoint_map: typing.Final[EndpointFieldMap] = {
        Endpoints.MARKET_DATA_DAILY_DIVIDEND_AND_SPLIT_ADJUSTED: {
            MarketDataDailyRow.date: PreprocessedFieldMapping(   # compensate pyarrow casting issues
                ['date'],
                [DataProviderFieldPreprocessors.cast_datetime_to_date]
            ),
            MarketDataDailyRow.open_dividend_and_split_adjusted: 'adjOpen',
            MarketDataDailyRow.high_dividend_and_split_adjusted: 'adjHigh',
            MarketDataDailyRow.low_dividend_and_split_adjusted: 'adjLow',
            MarketDataDailyRow.close_dividend_and_split_adjusted: 'adjClose',
            MarketDataDailyRow.volume_dividend_and_split_adjusted: 'volume',
        },
        Endpoints.MARKET_DATA_DAILY_SPLIT_ADJUSTED: {
            MarketDataDailyRow.date: PreprocessedFieldMapping(   # compensate pyarrow casting issues
                ['date'],
                [DataProviderFieldPreprocessors.cast_datetime_to_date]
            ),
            MarketDataDailyRow.open_split_adjusted: 'open',
            MarketDataDailyRow.high_split_adjusted: 'high',
            MarketDataDailyRow.low_split_adjusted: 'low',
            MarketDataDailyRow.close_split_adjusted: 'close',
            MarketDataDailyRow.volume_split_adjusted: 'volume',
            MarketDataDailyRow.vwap_split_adjusted: 'vwap',
        },
        Endpoints.MARKET_DATA_DAILY_UNADJUSTED: {
            MarketDataDailyRow.date: PreprocessedFieldMapping(   # compensate pyarrow casting issues
                ['date'],
                [DataProviderFieldPreprocessors.cast_datetime_to_date]
            ),
            MarketDataDailyRow.open: 'adjOpen',
            MarketDataDailyRow.high: 'adjHigh',
            MarketDataDailyRow.low: 'adjLow',
            MarketDataDailyRow.close: 'adjClose',
            MarketDataDailyRow.volume: 'volume',
        },
    }

    _split_data_endpoint_map: typing.Final[EndpointFieldMap] = {
        Endpoints.STOCK_SPLIT: {
            SplitDataRow.split_date: PreprocessedFieldMapping(   # compensate pyarrow casting issues
                ['date'],
                [DataProviderFieldPreprocessors.cast_datetime_to_date]
            ),
            SplitDataRow.numerator: 'numerator',
            SplitDataRow.denominator: 'denominator',
        },
    }

    # @todo: make enum
    _periods: typing.Final = {
        'annual': 'annual',
        'quarterly': 'quarter'
    }

    # the clock spec of the market data's daily rows
    _daily_clock_spec: typing.Final[ClockSpec] = ClockSpec(
        reference_period=ReferencePeriods.DAY,
        periods_per_row=1,
    )
    # the clock spec of the dividend and split rows, which are instants dated without a time
    _event_clock_spec: typing.Final[ClockSpec] = ClockSpec(
        reference_period=ReferencePeriods.DAY,
        periods_per_row=0,
    )
    # the clock spec of the fundamental data rows, for each configuration period
    _fundamental_period_clock_specs: typing.Final[dict[str, ClockSpec]] = {
        'annual': ClockSpec(
            reference_period=ReferencePeriods.YEAR,
            periods_per_row=1,
        ),
        'quarterly': ClockSpec(
            reference_period=ReferencePeriods.MONTH,
            periods_per_row=3,
        ),
    }

    def __init__(
        self,
        *,
        api_key: str | None,
    ):
        """
        Initialize the financial data provider, using its API key.

        Parameters
        ----------
        api_key : str | None
            The api key for connecting to the provider
        """
        if (
            api_key is None
            or len(api_key) < 1
        ):
            raise DataProviderMissingKeyError

        self.client = self._financial_modeling_prep_client(api_key=api_key)

    @classmethod
    def get_data_block_endpoint_tag_map(cls) -> DataBlockEndpointTagMap:
        return {
            DividendsDataBlock: cls._dividend_data_endpoint_map,
            FundamentalsDataBlock: cls._fundamental_data_endpoint_map,
            MarketDailyDataBlock: cls._market_data_endpoint_map,
            SplitsDataBlock: cls._split_data_endpoint_map,
        }

    def get_dividend_data(
        self,
        *,
        main_identifier: str,
        start_date: datetime.date,
        end_date: datetime.date,
    ) -> DividendData:
        """
        Get the dividend data from the FMP web service wrapped in a DividendData entity.

        Parameters
        ----------
        main_identifier
            the stock's ticker
        start_date
            The first date we're interested in
        end_date
            The last date we're interested in

        Returns
        -------
        DividendData

        Raises
        ------
        DataProviderApiError
            The subclass a request failed with
        """
        dividend_records = self.client.fetch_limited_records(
            self.Endpoints.STOCK_DIVIDEND,
            {
                'symbol': main_identifier,
            },
        )

        empty_dividend_data = DividendData(
            main_identifier=MainIdentifier(main_identifier),
            clock_spec=self._event_clock_spec,
            rows={}
        )
        try:
            endpoint_tables = DataProviderToolkit.create_endpoint_tables_from_json_mapping({
                self.Endpoints.STOCK_DIVIDEND:
                    json.dumps(dividend_records)
            })
            processed_endpoint_tables = DataProviderToolkit.process_endpoint_tables(
                data_block=DividendsDataBlock,
                endpoint_field_map=self._dividend_data_endpoint_map,
                endpoint_tables=endpoint_tables,
            )
            # @todo trim based on start and end dates
            consolidated_dividend_table_descending = DataProviderToolkit.consolidate_processed_endpoint_tables(
                processed_endpoint_tables=processed_endpoint_tables,
                table_merge_fields=[],
                predominant_order_descending=True,
                data_block=DividendsDataBlock,
            )
        except DataProviderToolkitNoDataError:
            msg = f"{main_identifier} dividend data endpoints returned no data"
            logging.getLogger(__name__).warning(msg)

            return empty_dividend_data

        except DataProviderToolkitDataError as error:
            self._log_unprocessable_data(
                main_identifier,
                'dividend',
                error,
            )

            return empty_dividend_data

        consolidated_dividend_table = consolidated_dividend_table_descending[::-1]

        ex_dividend_date_column_name = DividendsDataBlock.get_field_qualified_name(
            DividendsDataBlock.clock_sync_field
        )
        duplicate_ex_dividend_date_rows_mask = DataProviderToolkit.find_duplicate_column_value_rows_mask(
            consolidated_dividend_table,
            ex_dividend_date_column_name,
        )
        if duplicate_ex_dividend_date_rows_mask is not None:
            duplicate_dividend_columns_map = {
                DividendsDataBlock.get_field_qualified_name(
                    DividendDataRow.ex_dividend_date
                ): 'ex_dividend_date',
                DividendsDataBlock.get_field_qualified_name(
                    DividendDataRow.declaration_date
                ): 'declaration_date',
                DividendsDataBlock.get_field_qualified_name(
                    DividendDataRow.record_date
                ): 'record_date',
                DividendsDataBlock.get_field_qualified_name(
                    DividendDataRow.payment_date
                ): 'payment_date',
                DividendsDataBlock.get_field_qualified_name(
                    DividendDataRow.dividend
                ): 'dividend',
                DividendsDataBlock.get_field_qualified_name(
                    DividendDataRow.dividend_split_adjusted
                ): 'dividend_split_adjusted',
            }
            duplicate_dividend_rows_table = (
                consolidated_dividend_table
                .select(duplicate_dividend_columns_map.keys())
                .filter(duplicate_ex_dividend_date_rows_mask)
            )
            duplicate_output_table = DataProviderToolkit.format_consolidated_discrepancy_table_for_output(
                discrepancy_table=duplicate_dividend_rows_table,
                output_column_renames=duplicate_dividend_columns_map,
            )
            msg = "\n".join([
                f"{main_identifier} dividend data endpoint returned duplicate ex-dividend dates,",
                "omitting its dividend data. Duplicated dividends:",
                duplicate_output_table
            ])
            logging.getLogger(__name__).error(msg)

            return empty_dividend_data

        dividend_data = DividendsDataBlock.assemble_entities_from_consolidated_table(
            consolidated_table=consolidated_dividend_table,
            common_field_data={
                DividendData: {
                    DividendData.main_identifier: MarketInstrumentIdentifier(main_identifier),
                    DividendData.clock_spec: self._event_clock_spec,
                }
            }
        )

        return dividend_data    # noqa: RET504

    def get_fundamental_data(
        self,
        *,
        main_identifier: str,
        period: str,
        start_date: datetime.date,
        end_date: datetime.date,
    ) -> FundamentalData:
        """
        Get the FUNDAMENTAL data from the FMP web service wrapped in a fundamentalData entity.

        Parameters
        ----------
        main_identifier
            the stock's ticker
        period
            The period identifier
        start_date
            The first date we're interested in
        end_date
            The last date we're interested in

        Returns
        -------
        FundamentalData

        Raises
        ------
        DataProviderApiError
            The subclass a request failed with
        """
        statement_params = {
            'period': self._periods[period],
            'symbol': main_identifier,
        }
        # the income statement is requested first, so a free plan is detected before the other statements
        income_statement_records = self.client.fetch_limited_records(
            self.Endpoints.INCOME_STATEMENT,
            statement_params,
        )
        balance_sheet_records = self.client.fetch_limited_records(
            self.Endpoints.BALANCE_SHEET_STATEMENT,
            statement_params,
        )
        cash_flow_statement_records = self.client.fetch_limited_records(
            self.Endpoints.CASH_FLOW_STATEMENT,
            statement_params,
        )

        empty_fundamental_data = FundamentalData(
            main_identifier=MarketInstrumentIdentifier(main_identifier),
            clock_spec=self._fundamental_period_clock_specs[period],
            rows={}
        )
        try:
            endpoint_tables = DataProviderToolkit.create_endpoint_tables_from_json_mapping({
                self.Endpoints.BALANCE_SHEET_STATEMENT:
                    json.dumps(balance_sheet_records),
                self.Endpoints.CASH_FLOW_STATEMENT:
                    json.dumps(cash_flow_statement_records),
                self.Endpoints.INCOME_STATEMENT:
                    json.dumps(income_statement_records),
            })
            processed_endpoint_tables = DataProviderToolkit.process_endpoint_tables(
                data_block=FundamentalsDataBlock,
                endpoint_field_map=self._fundamental_data_endpoint_map,
                endpoint_tables=endpoint_tables,
            )
        except DataProviderToolkitNoDataError:
            msg = f"{main_identifier} fundamental data endpoints returned no data"
            logging.getLogger(__name__).warning(msg)

            return empty_fundamental_data

        except DataProviderToolkitDataError as error:
            self._log_unprocessable_data(
                main_identifier,
                'fundamental',
                error,
            )

            return empty_fundamental_data

        # Dropping only the income statements without a filing date would show older figures as the latest available
        # ones at the time, and break the rolling window calculations that need their rows present, even if empty
        statements_without_filing_date_reports = self._format_statements_without_filing_date(
            processed_endpoint_tables
        )
        if self.Endpoints.INCOME_STATEMENT in statements_without_filing_date_reports:
            msg = "\n".join([
                f"{main_identifier} fundamental data endpoints returned statements without a filing date,",
                "omitting its fundamental data. Statements without a filing date, per endpoint:",
                *statements_without_filing_date_reports.values(),
            ])
            logging.getLogger(__name__).error(msg)

            return empty_fundamental_data

        # The balance sheets and cash flow statements are optional, so the rows of the income statements do without them
        if len(statements_without_filing_date_reports) > 0:
            msg = "\n".join([
                " ".join([
                    f"{main_identifier} fundamental data endpoints returned balance sheet or",
                    "cash flow statements without a filing date.",
                ]),
                "Omitting the following statements, per endpoint:",
                *statements_without_filing_date_reports.values(),
            ])
            logging.getLogger(__name__).error(msg)

            processed_endpoint_tables = {
                endpoint: (
                    self._drop_statements_without_filing_date(table)
                    if endpoint in statements_without_filing_date_reports
                    else table
                )
                for (endpoint, table) in processed_endpoint_tables.items()
            }

        discrepant_keys_table = None
        # @todo put this try catch logic in a context manager ??
        # @todo trim based on start and end dates
        try:
            consolidated_fundamental_table_descending = DataProviderToolkit.consolidate_processed_endpoint_tables(
                processed_endpoint_tables=processed_endpoint_tables,
                table_merge_fields=[
                    FundamentalsDataBlock.clock_sync_field,
                    FundamentalDataRow.period_end_date,
                ],
                predominant_order_descending=True,
                data_block=FundamentalsDataBlock,
            )
        except DataProviderMultiEndpointDuplicateKeysError as error:
            key_rename_map = {
                FundamentalsDataBlock.get_field_qualified_name(
                    FundamentalsDataBlock.clock_sync_field
                ): 'filing_date',
                FundamentalsDataBlock.get_field_qualified_name(
                    FundamentalDataRow.period_end_date
                ): 'period_end_date',
            }
            duplicate_output_table = DataProviderToolkit.format_consolidated_discrepancy_table_for_output(
                discrepancy_table=error.duplicate_keys_table.select(key_rename_map.keys()),
                output_column_renames=key_rename_map
            )
            msg = "\n".join([
                f"{main_identifier} fundamental data endpoints returned duplicate filings for the same primary key,",
                "omitting its fundamental data. Duplicated filings:",
                duplicate_output_table
            ])
            logging.getLogger(__name__).error(msg)

            return empty_fundamental_data

        except DataProviderMultiEndpointCommonDataOrderError:
            msg = " ".join([
                f"{main_identifier} fundamental data endpoints have inconsistent filing_date order for common data,",
                "omitting its fundamental data"
            ])
            logging.getLogger(__name__).error(msg)

            return empty_fundamental_data

        except DataProviderMultiEndpointNullColumnsError as error:
            endpoint_tag_reports = []
            for (endpoint_name, entity_column_names) in error.null_type_columns.items():
                endpoint = self.Endpoints(endpoint_name)
                provider_tags = [
                    DataProviderToolkit.get_provider_tag_for_entity_column(
                        data_block=FundamentalsDataBlock,
                        endpoint=endpoint,
                        endpoint_field_map=self._fundamental_data_endpoint_map,
                        entity_column_name=entity_column_name,
                    )
                    for entity_column_name in entity_column_names
                ]
                endpoint_tag_reports.append(
                    f"{endpoint.value}: {', '.join(provider_tags)}"
                )
            msg = "\n".join([
                f"{main_identifier} fundamental data endpoints returned all-null columns,",
                "omitting its fundamental data. Affected tags per endpoint: ",
                *endpoint_tag_reports
            ])
            logging.getLogger(__name__).error(msg)

            return empty_fundamental_data

        except DataProviderMultiEndpointCommonDataDiscrepancyError as error:
            discrepancy_output_table = DataProviderToolkit.format_endpoint_discrepancy_table_for_output(
                data_block=FundamentalsDataBlock,
                discrepancy_table=error.discrepancies_table,
                endpoints_enum=self.Endpoints,
                endpoint_field_map=self._fundamental_data_endpoint_map,
            )
            msg = "\n".join([
                f"{main_identifier} fundamental data endpoints present discrepancies between common columns:",
                ", ".join(error.discrepant_columns),
                "Omitting fundamental data for the following filings, leaving it blank until the next filing:",
                discrepancy_output_table
            ])
            logging.getLogger(__name__).error(msg)

            # empty the conflicting values and retry
            discrepant_keys_table = error.discrepancies_table.select(error.key_column_names)
            no_discrepancy_processed_tables = DataProviderToolkit.empty_discrepant_processed_endpoint_tables_values(
                discrepancy_table=error.discrepancies_table,
                discrepant_column_names=error.discrepant_columns,
                processed_endpoint_tables=processed_endpoint_tables,
                key_column_names=error.key_column_names,
            )
            try:
                consolidated_fundamental_table_descending = DataProviderToolkit.consolidate_processed_endpoint_tables(
                    processed_endpoint_tables=no_discrepancy_processed_tables,
                    table_merge_fields=[
                        FundamentalsDataBlock.clock_sync_field,
                        FundamentalDataRow.period_end_date,
                    ],
                    predominant_order_descending=True,
                    data_block=FundamentalsDataBlock,
                )
            except DataProviderToolkitDataError as retry_error:
                self._log_unprocessable_data(
                    main_identifier,
                    'fundamental',
                    retry_error,
                )

                return empty_fundamental_data

        consolidated_fundamental_table = consolidated_fundamental_table_descending[::-1]
        filing_date_column_name = FundamentalsDataBlock.get_field_qualified_name(
            FundamentalsDataBlock.clock_sync_field
        )
        period_end_date_column_name = FundamentalsDataBlock.get_field_qualified_name(
            FundamentalDataRow.period_end_date
        )
        warning_output_columns_map = {
            filing_date_column_name: 'filing_date',
            period_end_date_column_name: 'period_end_date',
            FundamentalsDataBlock.get_field_qualified_name(
                FundamentalDataRow.fiscal_year
            ): 'fiscal_year',
            FundamentalsDataBlock.get_field_qualified_name(
                FundamentalDataRow.fiscal_period
            ): 'fiscal_period',
        }

        # @todo handle duplicate statement filings in data provider dataset
        # @todo filter rows where filing date is before period end date
        # @todo handle placeholder filing dates, which equal the period end date and have a midnight accepted date,
        #   making the rows available before their actual filing, like for most non-US listings

        missing_income_statement_rows_mask = (
            FundamentalsDataBlock.find_consolidated_table_missing_income_statement_rows(
                consolidated_fundamental_table
            )
        )

        # catch statements without an income statement whose filing dates can't be right, so there's no known date to
        # empty a row on
        early_rows_mask = (
            None
            if missing_income_statement_rows_mask is None
            else pyarrow.compute.and_(
                missing_income_statement_rows_mask,
                pyarrow.compute.less(
                    consolidated_fundamental_table[filing_date_column_name],
                    consolidated_fundamental_table[period_end_date_column_name],
                ).combine_chunks(),
            )
        )
        if (
            early_rows_mask is not None
            and pyarrow.compute.any(early_rows_mask).as_py()
        ):
            early_rows_table = (
                consolidated_fundamental_table
                .select(warning_output_columns_map.keys())
                .filter(early_rows_mask)
            )
            discrepancy_output_table = DataProviderToolkit.format_consolidated_discrepancy_table_for_output(
                discrepancy_table=early_rows_table,
                output_column_renames=warning_output_columns_map
            )
            msg = "\n".join([
                " ".join([
                    f"{main_identifier} has balance sheet or cash flow statements with no corresponding income",
                    "statement, and filed before the end of their periods.",
                ]),
                "Omitting the balance sheet and cash flow statements of the following filings:",
                discrepancy_output_table
            ])
            logging.getLogger(__name__).error(msg)

            possible_rows_mask = pyarrow.compute.invert(early_rows_mask)
            missing_income_statement_rows_mask = missing_income_statement_rows_mask.filter(possible_rows_mask)
            possible_fundamental_table = consolidated_fundamental_table.filter(possible_rows_mask)
        else:
            possible_fundamental_table = consolidated_fundamental_table

        # The rows with unusable data get emptied instead of dropped, as dropping them would carry the data of the
        # filing before them past their filing dates. That's done last, as finding the irregular filings and the
        # reporting frequency needs a period end date, even from the filings whose statements have several
        emptied_rows_mask = (
            pyarrow.array(
                [False] * possible_fundamental_table.num_rows,
                type=pyarrow.bool_(),
            )
            if discrepant_keys_table is None
            else DataProviderToolkit.find_table_rows_by_primary_key_mask(
                possible_fundamental_table,
                discrepant_keys_table,
            )
        )

        # catch filings whose statements end the same fiscal period on different dates
        mismatched_column_names = []
        mismatched_keys_table = None
        mismatched_rows_mask = FundamentalsDataBlock.find_consolidated_table_mismatched_period_end_rows(
            possible_fundamental_table
        )
        if mismatched_rows_mask is not None:
            mismatched_rows_table = (
                possible_fundamental_table
                .select(warning_output_columns_map.keys())
                .filter(mismatched_rows_mask)
            )
            discrepancy_output_table = DataProviderToolkit.format_consolidated_discrepancy_table_for_output(
                discrepancy_table=mismatched_rows_table,
                output_column_renames=warning_output_columns_map
            )
            msg = "\n".join([
                f"{main_identifier} has filings whose statements end the same fiscal period on different dates.",
                "Omitting fundamental data for the following filings, leaving it blank until the next filing:",
                discrepancy_output_table
            ])
            logging.getLogger(__name__).error(msg)

            # each of those filings has a row for each period end date, so only the one of the latest date is kept
            filing_column_names = FundamentalsDataBlock.get_consolidated_table_filing_column_names(
                possible_fundamental_table
            )
            period_column_names = [
                column_name
                for column_name in warning_output_columns_map
                if column_name != period_end_date_column_name
            ]
            compared_column_names = [
                column_name
                for column_name in filing_column_names
                if column_name not in period_column_names
            ]
            mismatched_filings_table = (
                possible_fundamental_table
                .select(filing_column_names)
                .filter(mismatched_rows_mask)
                .group_by(period_column_names)
                .aggregate([
                    *[
                        (
                            column_name,
                            'count_distinct',
                        )
                        for column_name in compared_column_names
                    ],
                    (
                        period_end_date_column_name,
                        'max',
                    ),
                ])
            )
            mismatched_column_names = [
                column_name
                for column_name in compared_column_names
                if pyarrow.compute.max(mismatched_filings_table[f'{column_name}_count_distinct']).as_py() > 1
            ]
            mismatched_keys_table = (
                mismatched_filings_table
                .select([
                    filing_date_column_name,
                    f'{period_end_date_column_name}_max',
                ])
                .rename_columns([
                    filing_date_column_name,
                    period_end_date_column_name,
                ])
            )
            single_period_end_rows_mask = pyarrow.compute.or_(
                pyarrow.compute.invert(mismatched_rows_mask),
                DataProviderToolkit.find_table_rows_by_primary_key_mask(
                    possible_fundamental_table,
                    mismatched_keys_table,
                ),
            )
            emptied_rows_mask = pyarrow.compute.or_(
                emptied_rows_mask,
                mismatched_rows_mask,
            ).filter(single_period_end_rows_mask)
            if missing_income_statement_rows_mask is not None:
                missing_income_statement_rows_mask = missing_income_statement_rows_mask.filter(
                    single_period_end_rows_mask
                )
            single_period_end_fundamental_table = possible_fundamental_table.filter(single_period_end_rows_mask)
        else:
            single_period_end_fundamental_table = possible_fundamental_table

        # catch filings without an income statement
        if missing_income_statement_rows_mask is not None:
            # the rows already getting emptied have been logged with their own problem
            missing_income_statement_rows_mask = pyarrow.compute.and_not(
                missing_income_statement_rows_mask,
                emptied_rows_mask,
            )
        if (
            missing_income_statement_rows_mask is not None
            and pyarrow.compute.any(missing_income_statement_rows_mask).as_py()
        ):
            missing_income_statement_rows_table = (
                single_period_end_fundamental_table
                .select(warning_output_columns_map.keys())
                .filter(missing_income_statement_rows_mask)
            )
            discrepancy_output_table = DataProviderToolkit.format_consolidated_discrepancy_table_for_output(
                discrepancy_table=missing_income_statement_rows_table,
                output_column_renames=warning_output_columns_map
            )
            msg = "\n".join([
                f"{main_identifier} has filings without an income statement.",
                "Omitting fundamental data for the following filings, leaving it blank until the next filing:",
                discrepancy_output_table
            ])
            logging.getLogger(__name__).error(msg)

            emptied_rows_mask = pyarrow.compute.or_(
                emptied_rows_mask,
                missing_income_statement_rows_mask,
            )

        # no row has any usable data, or there aren't any rows left
        if pyarrow.compute.all(emptied_rows_mask).as_py():
            return empty_fundamental_data

        # filter amendments
        irregular_rows_mask = FundamentalsDataBlock.find_consolidated_table_irregular_filing_rows(
            consolidated_table=single_period_end_fundamental_table,
            emptied_rows_mask=emptied_rows_mask,
        )
        if irregular_rows_mask is not None:
            irregular_rows_table = (
                single_period_end_fundamental_table
                .select(warning_output_columns_map.keys())
                .filter(irregular_rows_mask)
            )
            discrepancy_output_table = DataProviderToolkit.format_consolidated_discrepancy_table_for_output(
                discrepancy_table=irregular_rows_table,
                output_column_renames=warning_output_columns_map
            )
            msg = "\n".join([
                f"{main_identifier} presents irregular (amended or late) filings.",
                "Omitting fundamental data for the periods corresponding to the following filings:",
                discrepancy_output_table
            ])
            logging.getLogger(__name__).warning(msg)

            regular_rows_mask = pyarrow.compute.invert(irregular_rows_mask)
            regularized_fundamental_table = single_period_end_fundamental_table.filter(regular_rows_mask)
            emptied_rows_mask = emptied_rows_mask.filter(regular_rows_mask)
        else:
            regularized_fundamental_table = single_period_end_fundamental_table

        # the quarterly rows of half-yearly reporters span 6 months, so a company that changed its reporting
        # frequency only keeps the rows of its latest one, as its entity has a single clock spec
        superseded_frequency_rows_mask = (
            FundamentalsDataBlock.find_consolidated_table_superseded_frequency_rows(
                regularized_fundamental_table
            )
            if period == 'quarterly'
            else None
        )
        if superseded_frequency_rows_mask is not None:
            superseded_frequency_rows_table = (
                regularized_fundamental_table
                .select(warning_output_columns_map.keys())
                .filter(superseded_frequency_rows_mask)
            )
            discrepancy_output_table = DataProviderToolkit.format_consolidated_discrepancy_table_for_output(
                discrepancy_table=superseded_frequency_rows_table,
                output_column_renames=warning_output_columns_map
            )
            msg = "\n".join([
                f"{main_identifier} changed its reporting frequency, so its quarterly rows span different periods.",
                "Omitting fundamental data for the periods before its latest frequency, of the following filings:",
                discrepancy_output_table
            ])
            logging.getLogger(__name__).error(msg)

            latest_frequency_rows_mask = pyarrow.compute.invert(superseded_frequency_rows_mask)
            latest_frequency_fundamental_table = regularized_fundamental_table.filter(latest_frequency_rows_mask)
            emptied_rows_mask = emptied_rows_mask.filter(latest_frequency_rows_mask)
        else:
            latest_frequency_fundamental_table = regularized_fundamental_table

        row_span_months = (
            FundamentalsDataBlock.find_consolidated_table_row_span_months(
                latest_frequency_fundamental_table
            )
            if period == 'quarterly'
            else None
        )
        if row_span_months is None:
            fundamental_clock_spec = self._fundamental_period_clock_specs[period]
        else:
            fundamental_clock_spec = ClockSpec(
                reference_period=ReferencePeriods.MONTH,
                periods_per_row=row_span_months,
            )
        if fundamental_clock_spec != self._fundamental_period_clock_specs[period]:
            msg = " ".join([
                f"{main_identifier} doesn't report its fundamental data quarterly,",
                f"so its quarterly rows span {row_span_months} months each",
            ])
            logging.getLogger(__name__).warning(msg)

        # The rows get sorted because emptied rows don't make the late filings of earlier periods irregular, so those
        # can follow them
        output_fundamental_table = (
            self._empty_fundamental_rows(
                latest_frequency_fundamental_table,
                emptied_rows_mask=emptied_rows_mask,
                mismatched_column_names=mismatched_column_names,
                mismatched_keys_table=mismatched_keys_table,
            ).sort_by(filing_date_column_name)
            if pyarrow.compute.any(emptied_rows_mask).as_py()
            else latest_frequency_fundamental_table
        )
        fundamental_data = FundamentalsDataBlock.assemble_entities_from_consolidated_table(
            consolidated_table=output_fundamental_table,
            common_field_data={
                FundamentalData: {
                    FundamentalData.main_identifier: MarketInstrumentIdentifier(main_identifier),
                    FundamentalData.clock_spec: fundamental_clock_spec,
                }
            }
        )

        return fundamental_data     # noqa: RET504

    def get_market_data(
            self,
            *,
            main_identifier: str,
            start_date: datetime.date,
            end_date: datetime.date,
    ) -> MarketData:
        """
        Get the market data from the FMP web service wrapped in a MarketData entity.

        Parameters
        ----------
        main_identifier
            the stock's ticker
        start_date
            The first date we're interested in
        end_date
            The last date we're interested in

        Returns
        -------
        MarketData

        Raises
        ------
        DataProviderApiError
            The subclass a request failed with
        IdentifierNotFoundError
            When no endpoint returned any data for the identifier
        IdentifierUnprocessableDataError
            When the endpoints returned data that can't be processed, like unparseable dates or duplicate rows
        """
        unadjusted_records = self.client.fetch_daily_price_records(
            self.Endpoints.MARKET_DATA_DAILY_UNADJUSTED,
            symbol=main_identifier,
            start_date=start_date,
            end_date=end_date,
        )
        split_adjusted_records = self.client.fetch_daily_price_records(
            self.Endpoints.MARKET_DATA_DAILY_SPLIT_ADJUSTED,
            symbol=main_identifier,
            start_date=start_date,
            end_date=end_date,
        )
        dividend_and_split_adjusted_records = self.client.fetch_daily_price_records(
            self.Endpoints.MARKET_DATA_DAILY_DIVIDEND_AND_SPLIT_ADJUSTED,
            symbol=main_identifier,
            start_date=start_date,
            end_date=end_date,
        )
        try:
            endpoint_tables = DataProviderToolkit.create_endpoint_tables_from_json_mapping({
                self.Endpoints.MARKET_DATA_DAILY_DIVIDEND_AND_SPLIT_ADJUSTED:
                    json.dumps(dividend_and_split_adjusted_records),
                self.Endpoints.MARKET_DATA_DAILY_SPLIT_ADJUSTED:
                    json.dumps(split_adjusted_records),
                self.Endpoints.MARKET_DATA_DAILY_UNADJUSTED:
                    json.dumps(unadjusted_records),
            })
            processed_endpoint_tables = DataProviderToolkit.process_endpoint_tables(
                data_block=MarketDailyDataBlock,
                endpoint_field_map=self._market_data_endpoint_map,
                endpoint_tables=endpoint_tables,
            )
            consolidated_market_data_descending = DataProviderToolkit.consolidate_processed_endpoint_tables(
                processed_endpoint_tables=processed_endpoint_tables,
                table_merge_fields=[MarketDailyDataBlock.clock_sync_field],
                predominant_order_descending=True,
                data_block=MarketDailyDataBlock,
            )
        except DataProviderToolkitNoDataError as error:
            msg = f"{main_identifier} market data endpoints returned no data"

            raise IdentifierNotFoundError(msg) from error

        except DataProviderToolkitDataError as error:
            msg = f"{main_identifier} market data endpoints returned data that can't be processed: {error}"

            raise IdentifierUnprocessableDataError(msg) from error

        consolidated_market_data = consolidated_market_data_descending[::-1]
        market_data = MarketDailyDataBlock.assemble_entities_from_consolidated_table(
            consolidated_table=consolidated_market_data,
            common_field_data={
                MarketData: {
                    MarketData.main_identifier: MarketInstrumentIdentifier(main_identifier),
                    MarketData.clock_spec: self._daily_clock_spec,
                }
            }
        )

        return market_data  # noqa: RET504

    def get_split_data(
        self,
        *,
        main_identifier: str,
        start_date: datetime.date,
        end_date: datetime.date,
    ) -> SplitData:
        """
        Get the split data from the FMP web service wrapped in a SplitData entity.

        Parameters
        ----------
        main_identifier
            the stock's ticker
        start_date
            The first date we're interested in
        end_date
            The last date we're interested in

        Returns
        -------
        SplitData

        Raises
        ------
        DataProviderApiError
            The subclass a request failed with
        """
        split_records = self.client.fetch_limited_records(
            self.Endpoints.STOCK_SPLIT,
            {
                'symbol': main_identifier,
            },
        )

        empty_split_data = SplitData(
                main_identifier=MainIdentifier(main_identifier),
                clock_spec=self._event_clock_spec,
                rows={}
            )
        try:
            endpoint_tables = DataProviderToolkit.create_endpoint_tables_from_json_mapping({
                self.Endpoints.STOCK_SPLIT:
                    json.dumps(split_records)
            })
            processed_endpoint_tables = DataProviderToolkit.process_endpoint_tables(
                data_block=SplitsDataBlock,
                endpoint_field_map=self._split_data_endpoint_map,
                endpoint_tables=endpoint_tables,
            )
            # @todo trim based on start and end dates
            consolidated_split_table_descending = DataProviderToolkit.consolidate_processed_endpoint_tables(
                processed_endpoint_tables=processed_endpoint_tables,
                table_merge_fields=[],
                predominant_order_descending=True,
                data_block=SplitsDataBlock,
            )
        except DataProviderToolkitNoDataError:
            msg = f"{main_identifier} split data endpoints returned no data"
            logging.getLogger(__name__).warning(msg)

            return empty_split_data

        except DataProviderToolkitDataError as error:
            self._log_unprocessable_data(
                main_identifier,
                'split',
                error,
            )

            return empty_split_data

        consolidated_split_table = consolidated_split_table_descending[::-1]

        split_date_column_name = SplitsDataBlock.get_field_qualified_name(
            SplitsDataBlock.clock_sync_field
        )
        duplicate_split_date_rows_mask = DataProviderToolkit.find_duplicate_column_value_rows_mask(
            consolidated_split_table,
            split_date_column_name,
        )
        if duplicate_split_date_rows_mask is not None:
            duplicate_split_columns_map = {
                SplitsDataBlock.get_field_qualified_name(
                    SplitDataRow.split_date
                ): 'split_date',
                SplitsDataBlock.get_field_qualified_name(
                    SplitDataRow.numerator
                ): 'numerator',
                SplitsDataBlock.get_field_qualified_name(
                    SplitDataRow.denominator
                ): 'denominator',
            }
            duplicate_split_rows_table = (
                consolidated_split_table
                .select(duplicate_split_columns_map.keys())
                .filter(duplicate_split_date_rows_mask)
            )
            duplicate_output_table = DataProviderToolkit.format_consolidated_discrepancy_table_for_output(
                discrepancy_table=duplicate_split_rows_table,
                output_column_renames=duplicate_split_columns_map,
            )
            msg = "\n".join([
                f"{main_identifier} split data endpoint returned duplicate split dates,",
                "omitting its split data. Duplicated splits:",
                duplicate_output_table
            ])
            logging.getLogger(__name__).error(msg)

            return empty_split_data

        split_data = SplitsDataBlock.assemble_entities_from_consolidated_table(
            consolidated_table=consolidated_split_table,
            common_field_data={
                SplitData: {
                    SplitData.main_identifier: MarketInstrumentIdentifier(main_identifier),
                    SplitData.clock_spec: self._event_clock_spec,
                }
            }
        )

        return split_data   # noqa: RET504

    def initialize(
        self,
        *,
        configuration: Configuration,
    ) -> None:
        pass

    def validate_api_key(
        self,
    ) -> bool | None:
        """
        Validate that the API key used to init the class is valid, by making a test request.

        Returns
        -------
        Whether the API key is valid

        Raises
        ------
        DataProviderApiError
            The subclass the test request failed with, for any failure other than the key being rejected
        """
        try:
            self.client.fetch_records(
                self.Endpoints.SEARCH_TICKER,
                {
                    'query': self.CONNECTION_VALIDATION_TICKER,
                    'limit': '1',
                },
            )
        except DataProviderAuthenticationError:

            return False

        return True

    @staticmethod
    def _drop_statements_without_filing_date(
        statements_table: pyarrow.Table,
    ) -> pyarrow.Table:
        """
        Drop the statements without a filing date from an endpoint's table.

        Parameters
        ----------
        statements_table
            The processed table of a statements endpoint

        Returns
        -------
        The table of the remaining statements, without any columns when there are none, like the tables of the
        endpoints that returned no data, as the toolkit rejects the columns whose every value was null
        """
        filing_date_column_name = FundamentalsDataBlock.get_field_qualified_name(
            FundamentalsDataBlock.clock_sync_field
        )
        dated_statements_table = statements_table.filter(
            pyarrow.compute.is_valid(
                statements_table[filing_date_column_name]
            )
        )

        return (
            dated_statements_table
            if dated_statements_table.num_rows > 0
            else pyarrow.table({})
        )

    @staticmethod
    def _empty_fundamental_rows(
        consolidated_table: pyarrow.Table,
        *,
        emptied_rows_mask: pyarrow.BooleanArray,
        mismatched_column_names: list[str],
        mismatched_keys_table: pyarrow.Table | None,
    ) -> pyarrow.Table:
        """
        Empty the statements of the filings with unusable data, only keeping what's known about the filings.

        Parameters
        ----------
        consolidated_table
            The consolidated table of fundamental data rows
        emptied_rows_mask
            The mask of the rows with unusable data
        mismatched_column_names
            The names of the columns whose values change between the statements of the mismatched filings
        mismatched_keys_table
            The filing and period end dates of the filings whose statements end the same fiscal period on different
            dates, or None if there aren't any

        Returns
        -------
        The table without the statements of the emptied rows, nor the mismatched values
        """
        filing_column_names = FundamentalsDataBlock.get_consolidated_table_filing_column_names(consolidated_table)
        known_fundamental_table = DataProviderToolkit.empty_table_rows(
            consolidated_table,
            emptied_rows_mask=emptied_rows_mask,
            kept_column_names=filing_column_names,
        )
        if mismatched_keys_table is not None:
            known_fundamental_table = DataProviderToolkit.empty_table_rows(
                known_fundamental_table,
                emptied_rows_mask=DataProviderToolkit.find_table_rows_by_primary_key_mask(
                    known_fundamental_table,
                    mismatched_keys_table,
                ),
                kept_column_names=[
                    column_name
                    for column_name in known_fundamental_table.column_names
                    if column_name not in mismatched_column_names
                ],
            )

        # A row can't be built without these, so when any isn't known it only keeps its filing date, which the data
        # block packs as None
        required_column_names = [
            FundamentalsDataBlock.get_field_qualified_name(field)
            for field in (
                FundamentalDataRow.fiscal_period,
                FundamentalDataRow.fiscal_year,
                FundamentalDataRow.reported_currency,
            )
        ]
        unknown_rows_mask = functools.reduce(
            pyarrow.compute.or_,
            [
                known_fundamental_table[column_name].is_null()
                for column_name in required_column_names
            ],
        )

        return DataProviderToolkit.empty_table_rows(
            known_fundamental_table,
            emptied_rows_mask=pyarrow.compute.and_(
                emptied_rows_mask,
                unknown_rows_mask,
            ),
            kept_column_names=[
                FundamentalsDataBlock.get_field_qualified_name(FundamentalsDataBlock.clock_sync_field),
            ],
        )

    @classmethod
    def _format_statements_without_filing_date(
        cls,
        processed_endpoint_tables: ProcessedEndpointTables,
    ) -> dict[Endpoint, str]:
        """
        Format what identifies each statement without a filing date, so it can be reported to the data provider.

        Parameters
        ----------
        processed_endpoint_tables
            The processed tables of the statements endpoints

        Returns
        -------
        Mapping from each endpoint with statements without a filing date to its own name, followed by a table of those
        statements' period end, fiscal year and fiscal period under their tag names
        """
        filing_date_column_name = FundamentalsDataBlock.get_field_qualified_name(
            FundamentalsDataBlock.clock_sync_field
        )
        identifying_column_names = [
            FundamentalsDataBlock.get_field_qualified_name(field)
            for field in (
                FundamentalDataRow.period_end_date,
                FundamentalDataRow.fiscal_year,
                FundamentalDataRow.fiscal_period,
            )
        ]
        endpoint_reports = {}
        for (endpoint, table) in processed_endpoint_tables.items():
            if table.num_rows == 0:
                continue

            statements_without_filing_date_table = (
                table
                .filter(
                    pyarrow.compute.is_null(
                        table[filing_date_column_name]
                    )
                )
                .select(identifying_column_names)
            )
            if statements_without_filing_date_table.num_rows == 0:
                continue

            identifying_tag_names = [
                DataProviderToolkit.get_provider_tag_for_entity_column(
                    data_block=FundamentalsDataBlock,
                    endpoint=endpoint,
                    endpoint_field_map=cls._fundamental_data_endpoint_map,
                    entity_column_name=column_name,
                )
                for column_name in identifying_column_names
            ]
            statements_output_table = DataProviderToolkit.format_consolidated_discrepancy_table_for_output(
                discrepancy_table=statements_without_filing_date_table,
                output_column_renames=identifying_tag_names,
            )
            endpoint_reports[endpoint] = "\n".join([
                f"{endpoint}:",
                statements_output_table,
            ])

        return endpoint_reports

    @staticmethod
    def _log_unprocessable_data(
        main_identifier: str,
        data_name: str,
        error: DataProviderToolkitDataError,
    ) -> None:
        """
        Log as an error that an identifier's data is omitted, as its data caused an error processing it.

        Parameters
        ----------
        main_identifier
            The stock's ticker
        data_name
            The name of the data omitted, like dividend
        error
            The error the data caused
        """
        msg = "\n".join([
            f"{main_identifier} {data_name} data endpoints returned data that can't be processed,",
            f"omitting its {data_name} data:",
            str(error),
        ])
        logging.getLogger(__name__).error(msg)
