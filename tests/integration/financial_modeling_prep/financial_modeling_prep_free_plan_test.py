"""
Integration tests for the Financial Modeling Prep data provider with a free plan's API key.

These tests create the `financial_modeling_prep_mock` fixture module's provider, which is the production provider
with only its network replaced, with the free plan's API key, so every request is answered from the free plan session
instead of the live web service.

A free plan answers any ``limit`` above 5 with a 402 error, so the client asks for 5 instead from then on, logging a
warning, and the provider gets only the latest 5 statements, dividends and splits. A free plan also answers with a
402 error, but a different message, any symbol it doesn't cover, which includes the symbols no company is listed
under, and those errors must not be taken for the record limit.

Each test creates its own provider, as the client keeps what it learns of the plan for as long as it lives.
"""

import logging

import pytest

from kaxanuk.data_curator.data_blocks.base_data_block import BaseDataBlock
from kaxanuk.data_curator.data_blocks.dividends import DividendsDataBlock
from kaxanuk.data_curator.data_blocks.fundamentals import FundamentalsDataBlock
from kaxanuk.data_curator.data_blocks.market_daily import MarketDailyDataBlock
from kaxanuk.data_curator.data_blocks.splits import SplitsDataBlock
from kaxanuk.data_curator.exceptions import DataProviderPaymentError
from .fixtures import financial_modeling_prep_mock
from .fixtures.financial_modeling_prep_mock import (
    ANNUAL_CONFIGURATION,
    FREE_PLAN_API_KEY,
    FREE_PLAN_UNCOVERED_SYMBOL,
    HAPPY_PATH_SYMBOL,
    QUARTERLY_CONFIGURATION,
    UNKNOWN_SYMBOL,
)


FREE_PLAN_WARNING_TEXT = 'free plan detected'


@pytest.fixture
def provider() -> financial_modeling_prep_mock.FinancialModelingPrep:
    """
    Create a new mocked provider with the free plan's API key, answered from the free plan session.
    """
    return financial_modeling_prep_mock.FinancialModelingPrep(api_key=FREE_PLAN_API_KEY)


class TestValidateApiKey:
    def test_validate_api_key_of_free_plan(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.validate_api_key()

        assert result is True


class TestGetMarketData:
    def test_get_market_data_is_not_limited_by_free_plan(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=MarketDailyDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        expected_row_count = 252

        assert len(result.rows) == expected_row_count


class TestGetFundamentalData:
    def test_get_fundamental_data_annual_rows_are_the_latest_five_filings(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=FundamentalsDataBlock,
            configuration=ANNUAL_CONFIGURATION,
        )
        expected_row_keys = [
            '2022-10-28',
            '2023-11-03',
            '2024-11-01',
            '2025-10-31',
            '2026-11-03',
        ]

        assert list(result.rows) == expected_row_keys

    def test_get_fundamental_data_quarterly_rows_are_the_latest_five_filings(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        expected_row_keys = [
            '2025-10-31',
            '2026-01-30',
            '2026-05-01',
            '2026-07-31',
            '2026-11-03',
        ]

        assert list(result.rows) == expected_row_keys

    def test_get_fundamental_data_asks_for_free_plan_limit_once_refused(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        # only the first statement is refused, as the client asks for the other ones with the free plan's limit
        provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        requested_limits = [
            (
                received_request['path'],
                received_request['params']['limit'],
            )
            for received_request in provider.client._http_client.received_requests
        ]
        expected_requested_limits = [
            (
                '/stable/income-statement',
                '1000',
            ),
            (
                '/stable/income-statement',
                '5',
            ),
            (
                '/stable/balance-sheet-statement',
                '5',
            ),
            (
                '/stable/cash-flow-statement',
                '5',
            ),
        ]

        assert requested_limits == expected_requested_limits

    def test_get_fundamental_data_logs_free_plan_warning(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            provider.get_data_block_data(
                main_identifier=HAPPY_PATH_SYMBOL,
                data_block=FundamentalsDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )
        free_plan_warnings = [
            log_record
            for log_record in caplog.records
            if log_record.levelno == logging.WARNING
            and FREE_PLAN_WARNING_TEXT in log_record.getMessage()
        ]

        assert len(free_plan_warnings) == 1


class TestGetDividendData:
    def test_get_dividend_data_rows_are_the_latest_five_dividends(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=DividendsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        expected_row_keys = [
            '2025-11-10',
            '2026-02-09',
            '2026-05-11',
            '2026-08-10',
            '2026-11-12',
        ]

        assert list(result.rows) == expected_row_keys

    def test_get_dividend_data_asks_for_free_plan_limit_once_refused(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=DividendsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        requested_limits = [
            (
                received_request['path'],
                received_request['params']['limit'],
            )
            for received_request in provider.client._http_client.received_requests
        ]
        expected_requested_limits = [
            (
                '/stable/dividends',
                '1000',
            ),
            (
                '/stable/dividends',
                '5',
            ),
        ]

        assert requested_limits == expected_requested_limits


class TestGetSplitData:
    def test_get_split_data_rows_are_the_latest_five_splits(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        result = provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=SplitsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        expected_row_keys = [
            '1987-06-16',
            '2000-06-21',
            '2005-02-28',
            '2014-06-09',
            '2020-08-31',
        ]

        assert list(result.rows) == expected_row_keys

    def test_get_split_data_asks_for_free_plan_limit_once_refused(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=SplitsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        requested_limits = [
            (
                received_request['path'],
                received_request['params']['limit'],
            )
            for received_request in provider.client._http_client.received_requests
        ]
        expected_requested_limits = [
            (
                '/stable/splits',
                '1000',
            ),
            (
                '/stable/splits',
                '5',
            ),
        ]

        assert requested_limits == expected_requested_limits


class TestFreePlanDetection:
    def test_data_blocks_after_detection_ask_for_free_plan_limit_directly(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
    ) -> None:
        provider.get_data_block_data(
            main_identifier=HAPPY_PATH_SYMBOL,
            data_block=FundamentalsDataBlock,
            configuration=QUARTERLY_CONFIGURATION,
        )
        detection_request_count = len(provider.client._http_client.received_requests)
        for data_block in (
            DividendsDataBlock,
            SplitsDataBlock,
        ):
            provider.get_data_block_data(
                main_identifier=HAPPY_PATH_SYMBOL,
                data_block=data_block,
                configuration=QUARTERLY_CONFIGURATION,
            )
        requested_limits_after_detection = [
            (
                received_request['path'],
                received_request['params']['limit'],
            )
            for received_request in provider.client._http_client.received_requests[detection_request_count:]
        ]
        expected_requested_limits = [
            (
                '/stable/dividends',
                '5',
            ),
            (
                '/stable/splits',
                '5',
            ),
        ]

        assert requested_limits_after_detection == expected_requested_limits

    def test_free_plan_warning_is_logged_once_for_every_data_block(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            for (data_block, configuration) in (
                (
                    FundamentalsDataBlock,
                    ANNUAL_CONFIGURATION,
                ),
                (
                    FundamentalsDataBlock,
                    QUARTERLY_CONFIGURATION,
                ),
                (
                    DividendsDataBlock,
                    QUARTERLY_CONFIGURATION,
                ),
                (
                    SplitsDataBlock,
                    QUARTERLY_CONFIGURATION,
                ),
            ):
                provider.get_data_block_data(
                    main_identifier=HAPPY_PATH_SYMBOL,
                    data_block=data_block,
                    configuration=configuration,
                )
        free_plan_warnings = [
            log_record
            for log_record in caplog.records
            if log_record.levelno == logging.WARNING
            and FREE_PLAN_WARNING_TEXT in log_record.getMessage()
        ]

        assert len(free_plan_warnings) == 1


class TestSymbolOutsidePlan:
    @pytest.mark.parametrize(
        'symbol',
        [
            FREE_PLAN_UNCOVERED_SYMBOL,
            UNKNOWN_SYMBOL,
        ],
    )
    @pytest.mark.parametrize(
        'data_block',
        [
            DividendsDataBlock,
            FundamentalsDataBlock,
            MarketDailyDataBlock,
            SplitsDataBlock,
        ],
    )
    def test_get_data_block_data_raises_plain_payment_error(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        symbol: str,
        data_block: type[BaseDataBlock],
    ) -> None:
        # not its FinancialModelingPrepRecordLimitError subclass, which would make the client retry the request
        with pytest.raises(DataProviderPaymentError) as exception_info:
            provider.get_data_block_data(
                main_identifier=symbol,
                data_block=data_block,
                configuration=QUARTERLY_CONFIGURATION,
            )

        assert type(exception_info.value) is DataProviderPaymentError

    @pytest.mark.parametrize(
        'symbol',
        [
            FREE_PLAN_UNCOVERED_SYMBOL,
            UNKNOWN_SYMBOL,
        ],
    )
    def test_get_fundamental_data_is_not_retried_with_free_plan_limit(
        self,
        provider: financial_modeling_prep_mock.FinancialModelingPrep,
        symbol: str,
    ) -> None:
        with pytest.raises(DataProviderPaymentError):
            provider.get_data_block_data(
                main_identifier=symbol,
                data_block=FundamentalsDataBlock,
                configuration=QUARTERLY_CONFIGURATION,
            )
        requested_limits = [
            (
                received_request['path'],
                received_request['params']['limit'],
            )
            for received_request in provider.client._http_client.received_requests
        ]
        expected_requested_limits = [
            (
                '/stable/income-statement',
                '1000',
            ),
        ]

        assert requested_limits == expected_requested_limits
