"""
Package containing all our custom Exceptions.
"""
import datetime
import types
import typing

import pyarrow


class DataCuratorError(Exception):
    """Base class for all Data Curator exceptions."""


class DataCuratorUnhandledError(DataCuratorError):
    """Base class for exceptions that are not meant to be handled, but should crash the system."""


class ApiEndpointError(DataCuratorError):
    pass


class CalculationError(DataCuratorError):
    pass


class CalculationHelperError(CalculationError):
    pass


class ColumnBuilderCalculationError(DataCuratorError):
    """
    Raised when a calculation function fails, or returns something that can't be a column of the run.

    It's chained from the calculation's own error only when the calculation raised one.
    """

    def __init__(
        self,
        msg: str,
        *,
        calculation_module: types.ModuleType,
        column: str,
    ):
        # the module the calculation function was found in, which tells custom calculations from built-in ones:
        self.calculation_module = calculation_module
        # the calculated column whose calculation failed:
        self.column = column
        super().__init__(msg)


class ColumnBuilderCircularDependenciesError(DataCuratorError):
    pass


class ColumnBuilderClockError(DataCuratorError):
    """
    Raised when a data block's rows can't be synced to the master clock, due to the data its data provider passed.
    """

    def __init__(
        self,
        msg: str,
        *,
        data_block: type,
    ):
        # the data block whose rows can't be synced:
        self.data_block = data_block
        super().__init__(msg)


class ColumnBuilderCustomFunctionNotFoundError(DataCuratorError):
    pass


class ColumnBuilderMasterClockRowsError(DataCuratorError):
    """
    Raised when the master clock data block has no rows, or any of them has no usable data.
    """


class ColumnBuilderUnavailableEntityFieldError(DataCuratorError):
    pass


class ColumnBuilderUninitializedError(DataCuratorUnhandledError):
    pass


class ConfigurationError(DataCuratorError):
    pass


class ConfigurationHandlerError(DataCuratorError):
    pass


class DataBlockEmptyError(DataCuratorError):
    pass


class DataBlockEntityPackingError(DataCuratorError):
    """
    Raised when a data block can't pack one of its entities, like when a value of its row can't be converted.

    Parameters
    ----------
    entity_name
        The name of the entity that couldn't be packed
    clock_sync_field_name
        The name of the data block's clock sync field, whose value identifies the row
    clock_sync_value
        The row's value of the clock sync field
    """

    def __init__(
        self,
        entity_name: str,
        clock_sync_field_name: str,
        clock_sync_value: datetime.date | None,
    ):
        self.entity_name = entity_name
        self.clock_sync_field_name = clock_sync_field_name
        self.clock_sync_value = clock_sync_value
        super().__init__(
            f"Error packing {entity_name} for the row with {clock_sync_field_name} {clock_sync_value}"
        )


class DataBlockEntityMissingValueError(DataBlockEntityPackingError):
    """
    Raised when packing an entity whose row has data, but no value for one of its non-nullable fields.

    Parameters
    ----------
    entity_name
        The name of the entity that couldn't be packed
    clock_sync_field_name
        The name of the data block's clock sync field, whose value identifies the row
    clock_sync_value
        The row's value of the clock sync field
    field_name
        The name of the field missing its value
    """

    def __init__(
        self,
        entity_name: str,
        clock_sync_field_name: str,
        clock_sync_value: datetime.date | None,
        field_name: str,
    ):
        super().__init__(
            entity_name,
            clock_sync_field_name,
            clock_sync_value,
        )
        self.field_name = field_name
        # Replace the parent's generic message with one naming the field missing its value
        self.args = (
            " ".join([
                f"Missing value for non-nullable field {entity_name}.{field_name}",
                f"for the row with {clock_sync_field_name} {clock_sync_value}",
            ]),
        )


class DataBlockRowEntityError(DataBlockEntityPackingError):
    """
    Raised when a row's values fail the checks of one of its entities, naming the row the entity's error lacks.

    The entities making up part of a row, like the statements of a fundamental data row, don't hold the clock sync
    field identifying the row, so their errors can't name it. It's chained from the entity's error, whose message it
    repeats with the row at the end of its first line, the summary of the problem, so any lines detailing it, like
    the ones listing the fields of the wrong type, follow unchanged.

    Parameters
    ----------
    entity_name
        The name of the entity whose checks failed
    clock_sync_field_name
        The name of the data block's clock sync field, whose value identifies the row
    clock_sync_value
        The row's value of the clock sync field
    entity_error
        The error the entity raised
    """

    def __init__(
        self,
        entity_name: str,
        clock_sync_field_name: str,
        clock_sync_value: datetime.date | None,
        entity_error: 'EntityTypeError | EntityValueError',
    ):
        super().__init__(
            entity_name,
            clock_sync_field_name,
            clock_sync_value,
        )
        # Chained as if raised from the entity's error, as the data block collects it into a group instead
        self.__cause__ = entity_error
        # Replace the parent's generic message with the entity's, which names the field and its value
        entity_message = str(entity_error)
        (
            summary,
            line_break,
            details,
        ) = entity_message.partition("\n")
        self.args = (
            "".join([
                f"{summary} for the row with {clock_sync_field_name} {clock_sync_value}",
                line_break,
                details,
            ]),
        )


class DataBlockError(DataCuratorError):
    pass


class DataBlockIncorrectMappingTypeError(DataCuratorError):
    pass


class DataBlockIncorrectPackingStructureError(DataCuratorUnhandledError):
    pass


class DataBlockTypeConversionError(DataCuratorError):
    pass


class DataBlockTypeConversionNotImplementedError(DataBlockTypeConversionError):
    def __init__(
        self,
        conversion_type: str,
        original_value: typing.Any
    ):
        self.conversion_type = conversion_type
        self.original_value = original_value
        super().__init__(
            f"Unsupported value -> type conversion for {original_value} -> {conversion_type}"
        )


class DataBlockTypeConversionRuntimeError(DataCuratorError):
    def __init__(
        self,
        conversion_type: str,
        original_value: typing.Any
    ):
        self.conversion_type = conversion_type
        self.original_value = original_value
        super().__init__(
            f"Error during value -> type conversion for {original_value} -> {conversion_type}"
        )


class DataColumnError(DataCuratorError):
    pass


class DataColumnParameterError(DataColumnError):
    pass


class DataColumnSyncError(DataColumnError):
    pass


class DataCuratorErrorGroup(ExceptionGroup):
    pass


class DataBlockRowEntityErrorGroup(DataCuratorErrorGroup):
    pass


class DataProviderApiError(DataCuratorError):
    """
    Base class for the errors of a data provider's API, classified by how they need to be handled.

    Errors don't subclass it directly, but one of its two subclasses, which decide whether the request that raised
    them is worth retrying: `DataProviderRetryableError` for the errors that may not happen again, and
    `DataProviderNonRetryableError` for the ones that would. A provider's own errors subclass whichever applies, so
    the code retrying requests, like the `HttpClient` service, handles them without having to know them.

    Parameters
    ----------
    http_code
        The HTTP or provider-specific error code, if available
    message
        Detailed description of the error

    Attributes
    ----------
    http_code
        The numeric error code from the API
    retryable
        Whether the request that raised the error is worth retrying, set by each class
    """

    retryable: typing.ClassVar[bool] = False

    def __init__(
        self,
        http_code: int | None,
        message: str,
    ) -> None:
        self.http_code = http_code
        msg = "Data provider error"
        if http_code is not None:
            msg += f" (code {http_code})"
        msg += f": {message}"
        super().__init__(msg)


class DataProviderNonRetryableError(DataProviderApiError):
    """
    Base class for the API errors that would happen again, so the request that raised them is not retried.

    Parameters
    ----------
    http_code
        The HTTP or provider-specific error code, if available
    message
        Detailed description of the error
    """

    retryable: typing.ClassVar[bool] = False


class DataProviderRetryableError(DataProviderApiError):
    """
    Base class for the API errors that may not happen again, so the request that raised them is worth retrying.

    Parameters
    ----------
    http_code
        The HTTP or provider-specific error code, if available
    message
        Detailed description of the error
    retry_after
        The seconds the provider asked to wait before retrying, if it said

    Attributes
    ----------
    retry_after
        The seconds the provider asked to wait before retrying, or None if it didn't say
    """

    retryable: typing.ClassVar[bool] = True

    def __init__(
        self,
        http_code: int | None,
        message: str,
        *,
        retry_after: float | None = None,
    ) -> None:
        self.retry_after = retry_after
        super().__init__(http_code, message)


class DataProviderAuthenticationError(DataProviderNonRetryableError):
    """
    Raised when the provider rejects the credentials, like a missing, invalid or revoked API key.

    Triggered by HTTP 401 responses, or 400 responses containing authentication related error messages (e.g.,
    ``invalid_grant``, ``invalid_client``).

    Parameters
    ----------
    http_code
        The HTTP error code (typically 401 or 400)
    message
        Detailed description of the authentication failure
    """


class DataProviderAuthorizationError(DataProviderNonRetryableError):
    """
    Raised when the credentials are accepted, but don't grant access to the requested resource.

    Triggered by HTTP 403 responses.

    Parameters
    ----------
    http_code
        The HTTP error code (typically 403)
    message
        Detailed description of the authorization failure
    """


class DataProviderConnectionError(DataProviderRetryableError):
    """
    Raised when the provider can't be reached, or the connection fails before the whole response arrives.

    Covers timeouts, DNS and TLS failures, and connections dropped by either side, which carry no HTTP code.

    Parameters
    ----------
    http_code
        Always None, as no HTTP response was received
    message
        Detailed description of the connection failure
    """


class DataProviderDataNotFoundError(DataProviderNonRetryableError):
    """
    Raised when requested data is not available for the given tickers.

    The API returned successfully but contains no data for the
    requested instruments.

    Parameters
    ----------
    tickers : list[str]
        List of ticker symbols for which data was not found.
    message : str, optional
        Custom error message. If not provided, a default message listing
        the tickers will be generated.

    Attributes
    ----------
    tickers : list[str]
        The ticker symbols that had no data available.
    """

    def __init__(
        self,
        tickers: list[str],
        message: str | None = None
    ) -> None:
        self.tickers = tickers
        msg = message or f"No data found for tickers: {', '.join(tickers)}"
        super().__init__(None, msg)


class DataProviderDataTruncationError(DataProviderRetryableError):
    """
    Raised when silent data truncation is detected in the API response.

    This occurs when the API returns data for fewer tickers than
    were requested, without reporting an error.

    Parameters
    ----------
    missing_tickers : list[str]
        List of ticker symbols that were requested but not returned.
    message : str, optional
        Custom error message. If not provided, a default message listing
        the missing tickers will be generated.

    Attributes
    ----------
    missing_tickers : list[str]
        The ticker symbols that were silently dropped from the response.
    """

    def __init__(
        self,
        missing_tickers: list[str],
        message: str | None = None,
    ) -> None:
        self.missing_tickers = missing_tickers
        msg = message or (
            f"Response truncated: missing {len(missing_tickers)} tickers: "
            f"{', '.join(missing_tickers)}"
        )
        super().__init__(None, msg)


class DataProviderFatalError(DataProviderNonRetryableError):
    """
    Raised on fatal errors that should not be retried.

    Indicates fundamental issues that cannot be resolved by retrying,
    such as invalid field parameters, bad request parameters, or
    unrecognized query values.

    Parameters
    ----------
    error_code : int | None
        The provider error code, if available.
    message : str
        Detailed description of the fatal error.

    Attributes
    ----------
    error_code : int | None
        The numeric error code from the provider API.
    """

    def __init__(self, error_code: int | None, message: str) -> None:
        self.error_code = error_code
        super().__init__(error_code, message)


class DataProviderGatewayTimeoutError(DataProviderRetryableError):
    """
    Raised on gateway timeout errors.

    Indicates the upstream server did not respond in time. The request
    should be retried with a smaller ticker batch.

    Parameters
    ----------
    http_code
        The HTTP or provider-specific timeout error code
    message
        Detailed description of the gateway timeout error
    retry_after
        The seconds the provider asked to wait before retrying, if it said
    """


class DataProviderIncorrectMappingTypeError(DataCuratorError):
    pass


class DataProviderMissingKeyError(DataCuratorError):
    pass


class DataProviderOverloadError(DataProviderRetryableError):
    """
    Raised when the data provider backend is overloaded.

    Triggered by responses indicating backend capacity issues.
    The request should be retried with a smaller ticker batch.

    Parameters
    ----------
    http_code
        The HTTP error code
    message
        Detailed description of the backend overload error
    retry_after
        The seconds the provider asked to wait before retrying, if it said
    """


class DataProviderParsingError(DataCuratorError):
    pass


class DataProviderPaymentError(DataProviderNonRetryableError):
    """
    Raised when the account's plan doesn't cover the request, like a premium endpoint, symbol or parameter value.

    Triggered by HTTP 402 responses. The data orchestrator skips the identifier that raised it, as other identifiers
    may still be covered.

    Parameters
    ----------
    http_code
        The HTTP error code (typically 402)
    message
        Detailed description of what the plan doesn't cover
    """


class DataProviderRateLimitError(DataProviderRetryableError):
    """
    Raised when the API rate limit has been exceeded.

    Triggered by HTTP 429 or 503 responses. The caller should wait
    before retrying the same request.

    Parameters
    ----------
    http_code
        The HTTP error code (typically 429 or 503)
    message
        Detailed description of the rate limit error
    retry_after
        The seconds the provider asked to wait before retrying, if it said
    """


class DataProviderServerError(DataProviderRetryableError):
    """
    Raised on generic retryable server errors.

    Triggered by HTTP 500, 408, or other unclassified error codes.
    The caller should retry with standard exponential backoff.

    Parameters
    ----------
    http_code
        The HTTP error code
    message
        Detailed description of the server error
    retry_after
        The seconds the provider asked to wait before retrying, if it said
    """


class DataProviderSessionQuotaError(DataProviderAuthenticationError):
    """
    Raised when the provider session quota has been exceeded.

    A specific authentication-related error triggered by responses
    indicating the maximum number of concurrent sessions has been reached.

    Parameters
    ----------
    http_code
        The HTTP error code (typically 400)
    message
        Detailed description of the session quota error
    """


class DataProviderToolkitError(DataCuratorError):
    """
    Base class for the errors raised by the data provider toolkit, classified by how they need to be handled.

    Errors don't subclass it directly, but one of its subclasses, which decide who has to handle them:
    `DataProviderToolkitArgumentError` and `DataProviderToolkitRuntimeError` for the bugs of the toolkit or of the
    data provider calling it, which aren't handled but fixed, `DataProviderToolkitNoDataError` for a data provider
    returning no data, and `DataProviderToolkitDataError` for the data a data provider returned that can't be
    processed as returned.
    """


class DataProviderToolkitArgumentError(DataProviderToolkitError):
    """
    Raised when the toolkit is called with arguments it can't work with, which is a bug of its caller.
    """


class DataProviderToolkitDataError(DataProviderToolkitError):
    """
    Base class for the errors caused by the data a data provider returned, which can't be processed as returned.

    The data provider handles them by omitting the data, or skipping the identifier whose data can't be omitted, as
    they say nothing about the other identifiers' data.
    """


class DataProviderMultiEndpointCommonDataDiscrepancyError(DataProviderToolkitDataError):
    """
    Raised when the endpoints returned different values in the columns they have in common, for the same rows.

    Parameters
    ----------
    discrepant_columns
        The names of the columns with different values
    discrepancies_table
        The rows with different values, with each endpoint's values
    key_column_names
        The names of the primary key columns of the rows
    """

    def __init__(
        self,
        discrepant_columns: set[str],
        discrepancies_table: pyarrow.Table,
        key_column_names: list[str],
    ):
        self.discrepant_columns = discrepant_columns
        self.discrepancies_table = discrepancies_table
        self.key_column_names = key_column_names
        super().__init__(
            "Discrepancies found between common columns across multiple endpoints."
        )


class DataProviderMultiEndpointCommonDataOrderError(DataProviderToolkitDataError):
    """
    Raised when the endpoints returned the rows of the same primary keys in orders that contradict each other.
    """


class DataProviderMultiEndpointDuplicateKeysError(DataProviderToolkitDataError):
    """
    A data provider endpoint returned multiple rows sharing the same primary key.

    Parameters
    ----------
    duplicate_keys_table
        Table containing the offending primary key rows that appeared more
        than once in a single endpoint's output.
    key_column_names
        Names of the primary key columns whose combination must be unique.
    """

    def __init__(
        self,
        duplicate_keys_table: pyarrow.Table,
        key_column_names: list[str],
    ):
        self.duplicate_keys_table = duplicate_keys_table
        self.key_column_names = key_column_names
        super().__init__(
            "Primary key merge table contains duplicate rows."
        )


class DataProviderMultiEndpointNullColumnsError(DataProviderToolkitDataError):
    """
    The data provider returned one or more columns whose every value is null.

    Parameters
    ----------
    null_type_columns
        Mapping from endpoint identifier to the list of all-null column
        names that endpoint returned.
    """

    def __init__(
        self,
        null_type_columns: dict[str, list[str]],
    ):
        self.null_type_columns = null_type_columns
        super().__init__(
            f"Endpoints returned all-null columns: {null_type_columns}"
        )


class DataProviderMultiEndpointNullKeysError(DataProviderToolkitDataError):
    """
    Raised when endpoints returned records with values, but none in their primary key columns, so they can't be merged.

    Its message lists the records, with every value they have, so they can be found in the endpoints' responses. The
    records without any value at all aren't included, as they're only empty records padding a table.

    Parameters
    ----------
    key_column_names
        The names of the primary key columns
    null_key_records
        Mapping from each endpoint to the table of its records without any primary key value
    """

    # the most records of each endpoint the message lists:
    LISTED_RECORDS_PER_ENDPOINT = 5

    def __init__(
        self,
        key_column_names: list[str],
        null_key_records: dict[str, pyarrow.Table],
    ):
        self.key_column_names = key_column_names
        self.null_key_records = null_key_records
        record_lines = []
        for (endpoint, records_table) in null_key_records.items():
            listed_records_table = records_table.slice(
                0,
                self.LISTED_RECORDS_PER_ENDPOINT,
            )
            for record in listed_records_table.to_pylist():
                record_values = ", ".join([
                    f"{column_name}={value}"
                    for (column_name, value) in record.items()
                ])
                record_lines.append(f"{endpoint}: {record_values}")

            unlisted_record_count = records_table.num_rows - listed_records_table.num_rows
            if unlisted_record_count:
                record_lines.append(f"{endpoint}: and {unlisted_record_count} more")

        key_columns = ", ".join(key_column_names)
        message = "\n\t".join([
            f"Endpoints returned records without a value in any of their primary key columns, {key_columns}:",
            *record_lines,
        ])
        super().__init__(message)


class DataProviderToolkitDataConversionError(DataProviderToolkitDataError):
    """
    A data provider's response holds a value the toolkit can't convert to its column's type, like a date that isn't
    one, or a number given as text in some of its records.
    """


class DataProviderToolkitNoDataError(DataProviderToolkitError):
    """
    Raised when every endpoint table to process is empty, as the data provider returned no data.
    """


class DataProviderToolkitRuntimeError(DataProviderToolkitError):
    """
    Raised when the toolkit fails at processing data it should be able to, which is a bug of the toolkit or of the
    data provider calling it.
    """


class DataProviderTooManyTickersError(ApiEndpointError):
    """
    Raised when the data provider cannot process the requested ticker list
    even after internal chunking and retries.

    This signals to the orchestrator (via ApiEndpointError) that the
    user should reduce the number of tickers in their configuration.

    Parameters
    ----------
    total : int
        Total number of tickers that were requested.
    failed : int
        Number of tickers that failed after all retry attempts.
    message : str, optional
        Custom error message.
    """

    def __init__(self, total: int, failed: int, message: str | None = None) -> None:
        self.total = total
        self.failed = failed
        msg = message or (
            f"Data provider failed for {failed}/{total} tickers after internal "
            f"chunking. Reduce the number of tickers in your configuration."
        )
        super().__init__(msg)


class DividendDataEmptyError(DataCuratorError):
    pass


class DividendDataRowError(DataCuratorError):
    pass


class EntityFieldTypeError(DataCuratorError):
    pass


class EntityProcessingError(DataCuratorError):
    pass


class EntityTypeError(DataCuratorError):
    pass


class EntityValueError(DataCuratorError):
    pass


class ExtensionFailedError(DataCuratorError):
    pass


class ExtensionNotFoundError(DataCuratorError):
    pass


class FileNameError(DataCuratorError):
    pass


class FundamentalDataNoIncomeError(DataCuratorError):
    def __init__(self):
        msg = "No income data obtained for the selected period"
        super().__init__(msg)


class FundamentalDataNonChronologicalStatementWithoutOriginalDateError(DataCuratorError):
    def __init__(self):
        msg = "Non-chronological (possible amendment) statement found without original date"
        super().__init__(msg)


class FundamentalDataUnsortedRowDatesError(DataCuratorError):
    def __init__(self):
        msg = " ".join([
                "FundamentalData.rows are not correctly sorted by date,",
                "this usually indicates missing or amended statements"
            ])
        super().__init__(msg)


class IdentifierDataRetrievalError(DataCuratorError):
    """
    Base class for the errors of a data provider that couldn't retrieve an identifier's data.

    The data orchestrator skips the identifier's output and carries on with the run, as the error says nothing about
    the other identifiers' data. A data provider's own reasons subclass it, so the orchestrator handles them without
    having to know them.
    """


class IdentifierNotFoundError(IdentifierDataRetrievalError):
    """
    Raised when the data provider has no data for the identifier, like for a symbol no company is listed under.
    """


class IdentifierUnprocessableDataError(IdentifierDataRetrievalError):
    """
    Raised when the data a data provider returned for an identifier can't be processed, and can't be omitted either.

    Data providers raise it from the error their data caused, for the data they can't just omit, like the market data
    every output is synced to.
    """


class InjectedDependencyError(DataCuratorError):
    pass


class MarketDataEmptyError(DataCuratorError):
    pass


class MarketDataRowError(DataCuratorError):
    pass


class OutputHandlerError(DataCuratorError):
    pass


class PassedArgumentError(DataCuratorError):
    pass


class SplitDataEmptyError(DataCuratorError):
    pass


class SplitDataRowError(DataCuratorError):
    pass
