import datetime
import logging
import types

import pyarrow
import pytest

from kaxanuk.data_curator.data_blocks.base_data_block import BaseDataBlock
from kaxanuk.data_curator.data_blocks.market_daily import MarketDailyDataBlock
from kaxanuk.data_curator.data_curator import (
    _format_calculation_error_message,
    main,
)
from kaxanuk.data_curator.data_providers import DataProviderInterface
from kaxanuk.data_curator.entities import (
    BaseDataEntity,
    Configuration,
)
from kaxanuk.data_curator.exceptions import (
    ColumnBuilderCalculationError,
    DataProviderServerError,
    IdentifierNotFoundError,
    InjectedDependencyError,
)
from kaxanuk.data_curator.features import calculations
from kaxanuk.data_curator.output_handlers import OutputHandlerInterface
from kaxanuk.data_curator.services.data_provider_toolkit import DataBlockEndpointTagMap
from .services.column_builder.fixtures import data_block_entities


CUSTOM_CALCULATION_MODULE = types.ModuleType('custom_calculations')
CUSTOM_CALCULATION_MODULE.__file__ = 'Config/custom_calculations.py'

# a run over the single day of the column builder fixtures' market data
CONFIGURATION = Configuration(
    start_date=datetime.date(2024, 1, 30),
    end_date=datetime.date(2024, 1, 30),
    period='annual',
    identifiers=(
        'TEST',
    ),
    columns=(
        'm_close',
    ),
)


class StubDataProvider(DataProviderInterface):
    """
    Data provider of the market data block, answering with a given entity, or raising a given error.
    """

    def __init__(
        self,
        *,
        entity: BaseDataEntity = data_block_entities.MARKET_DATA,
        error: Exception | None = None,
    ):
        self._entity = entity
        self._error = error

    @classmethod
    def get_data_block_endpoint_tag_map(cls) -> DataBlockEndpointTagMap:
        """
        Declare the market data block as the only one the provider supplies.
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
        Return the given entity, or raise the given error.
        """
        if self._error is not None:

            raise self._error

        return self._entity

    def initialize(
        self,
        *,
        configuration: Configuration,
    ) -> None:
        """
        Do nothing, as there's nothing to initialize.
        """

    def validate_api_key(self) -> bool:
        """
        Accept the API key, as there's none.
        """
        return True


class StubOutputHandler(OutputHandlerInterface):
    """
    Output handler discarding the columns it's given, or raising a given error.
    """

    def __init__(
        self,
        *,
        error: Exception | None = None,
    ):
        self._error = error

    def output_data(
        self,
        *,
        main_identifier: str,
        columns: pyarrow.Table,
    ) -> bool:
        """
        Discard the columns, or raise the given error.
        """
        if self._error is not None:

            raise self._error

        return True


def failing_calculation() -> None:
    """
    Raise the error of a failing calculation.
    """
    msg = "Test calculation error"

    raise ValueError(msg)


def raise_calculation_error(calculation_module: types.ModuleType) -> None:
    """
    Call the failing calculation, reporting its error like the ColumnBuilder does.
    """
    try:
        failing_calculation()
    except ValueError as error:
        msg = "Calculation c_failing_calculation raised ValueError: Test calculation error"

        raise ColumnBuilderCalculationError(
            msg,
            calculation_module=calculation_module,
            column='c_failing_calculation',
        ) from error


@pytest.fixture
def built_in_calculation_error():
    with pytest.raises(ColumnBuilderCalculationError) as error_info:
        raise_calculation_error(calculations)

    return error_info.value


@pytest.fixture
def custom_calculation_error():
    with pytest.raises(ColumnBuilderCalculationError) as error_info:
        raise_calculation_error(CUSTOM_CALCULATION_MODULE)

    return error_info.value


class TestMain:
    def test_data_provider_api_error_is_logged_as_critical_with_its_retrieval(
        self,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        data_provider = StubDataProvider(
            error=DataProviderServerError(
                500,
                "Internal Server Error",
            ),
        )
        with caplog.at_level(logging.WARNING):
            main(
                configuration=CONFIGURATION,
                data_block_providers={
                    MarketDailyDataBlock: data_provider,
                },
                output_handlers=[
                    StubOutputHandler(),
                ],
            )
        critical_messages = [
            log_record.getMessage()
            for log_record in caplog.records
            if log_record.levelno == logging.CRITICAL
        ]
        expected_critical_messages = [
            "\n".join([
                " ".join([
                    "kaxanuk.data_curator.exceptions.DataProviderServerError:",
                    "Data provider error (code 500): Internal Server Error",
                ]),
                "while retrieving the MarketDailyDataBlock data of TEST from the StubDataProvider data provider",
            ]),
        ]

        assert critical_messages == expected_critical_messages

    def test_identifier_retrieval_error_log_leaves_out_its_note(
        self,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        data_provider = StubDataProvider(
            error=IdentifierNotFoundError("TEST market data endpoints returned no data"),
        )
        with caplog.at_level(logging.WARNING):
            main(
                configuration=CONFIGURATION,
                data_block_providers={
                    MarketDailyDataBlock: data_provider,
                },
                output_handlers=[
                    StubOutputHandler(),
                ],
            )
        error_messages = [
            log_record.getMessage()
            for log_record in caplog.records
            if log_record.levelno == logging.ERROR
        ]
        expected_error_messages = [
            "\n  ".join([
                "TEST skipping output as it presented the following error during data retrieval:",
                "TEST market data endpoints returned no data",
            ]),
        ]

        assert error_messages == expected_error_messages

    def test_unexpected_column_building_error_gets_note_naming_its_identifier(self) -> None:
        # the market data block's entity is the wrong one, which the column builder rejects
        data_provider = StubDataProvider(
            entity=data_block_entities.DIVIDEND_DATA,
        )
        with pytest.raises(InjectedDependencyError) as error_info:
            main(
                configuration=CONFIGURATION,
                data_block_providers={
                    MarketDailyDataBlock: data_provider,
                },
                output_handlers=[
                    StubOutputHandler(),
                ],
            )

        assert error_info.value.__notes__ == [
            "while building the columns of TEST",
        ]

    def test_unexpected_output_error_gets_note_naming_its_output_handler(self) -> None:
        output_handler = StubOutputHandler(
            error=RuntimeError("Unexpected output error"),
        )
        with pytest.raises(RuntimeError) as error_info:
            main(
                configuration=CONFIGURATION,
                data_block_providers={
                    MarketDailyDataBlock: StubDataProvider(),
                },
                output_handlers=[
                    output_handler,
                ],
            )

        assert error_info.value.__notes__ == [
            "while outputting the columns of TEST through the StubOutputHandler output handler",
        ]

    def test_unexpected_retrieval_error_gets_note_naming_its_retrieval(self) -> None:
        data_provider = StubDataProvider(
            error=RuntimeError("Unexpected retrieval error"),
        )
        with pytest.raises(RuntimeError) as error_info:
            main(
                configuration=CONFIGURATION,
                data_block_providers={
                    MarketDailyDataBlock: data_provider,
                },
                output_handlers=[
                    StubOutputHandler(),
                ],
            )

        assert error_info.value.__notes__ == [
            "while retrieving the MarketDailyDataBlock data of TEST from the StubDataProvider data provider",
        ]


class TestPrivateFormatCalculationErrorMessage:
    def test_custom_calculation(self, custom_calculation_error):
        result = _format_calculation_error_message(
            custom_calculation_error,
            custom_calculation_modules=[CUSTOM_CALCULATION_MODULE],
            main_identifier='TEST',
        )
        expected = " ".join([
            "Custom calculation c_failing_calculation in Config/custom_calculations.py",
            "failed for TEST, stopping the run:",
        ])

        assert result.startswith(expected)

    def test_built_in_calculation(self, built_in_calculation_error):
        result = _format_calculation_error_message(
            built_in_calculation_error,
            custom_calculation_modules=[CUSTOM_CALCULATION_MODULE],
            main_identifier='TEST',
        )

        assert result.startswith("Built-in calculation c_failing_calculation in ")

    def test_traceback_from_calculation_function(self, custom_calculation_error):
        result = _format_calculation_error_message(
            custom_calculation_error,
            custom_calculation_modules=[CUSTOM_CALCULATION_MODULE],
            main_identifier='TEST',
        )

        assert 'in failing_calculation' in result

    def test_traceback_without_calling_frame(self, custom_calculation_error):
        # The frame calling the calculation is the Data Curator's own
        result = _format_calculation_error_message(
            custom_calculation_error,
            custom_calculation_modules=[CUSTOM_CALCULATION_MODULE],
            main_identifier='TEST',
        )

        assert 'in raise_calculation_error' not in result

    def test_calculation_error_message(self, custom_calculation_error):
        result = _format_calculation_error_message(
            custom_calculation_error,
            custom_calculation_modules=[CUSTOM_CALCULATION_MODULE],
            main_identifier='TEST',
        )

        assert result.endswith("ValueError: Test calculation error")

    def test_calculation_output_error_without_traceback(self):
        # The calculation returned something that can't be a column, so it raised no error of its own
        error = ColumnBuilderCalculationError(
            "Calculation c_wrong_length_calculation returned 2 rows",
            calculation_module=CUSTOM_CALCULATION_MODULE,
            column='c_wrong_length_calculation',
        )
        result = _format_calculation_error_message(
            error,
            custom_calculation_modules=[CUSTOM_CALCULATION_MODULE],
            main_identifier='TEST',
        )

        assert 'Traceback' not in result

