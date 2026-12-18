"""
Stand-in for the Financial Modeling Prep web service, answering the provider's requests with recorded responses.

Only the network is replaced: every request goes through the production provider, client and HTTP client, down to
the `_open_request` method that `RecordedHttpClient` overrides, so the recorded responses, failed ones included, are
handled exactly like live ones.

A recorded session holds what the web service answered to some requests made with an API key, as the account behind
a key decides the answers, like a free plan's record limits. The tests pick the sessions to be answered from by the
API key they create the provider with, among the keys of `RECORDED_SESSION_FILE_NAMES`. The paid plan's key is
answered from its happy path session along with the session of each edge case, which are recorded from real companies
whose data shows a problem the provider handles, each under an anonymized symbol of its own. The problems no real
company's data was found with are derived from a real company's data, with the smallest change that adds them.

Each session is a pickle file in this folder holding only builtin types, so it doesn't depend on any class::

    {
        'exchanges': [
            {
                'request': {
                    'path': '/stable/income-statement',
                    'params': {'limit': '1000', 'period': 'quarter', 'symbol': 'KXFM'},
                },
                'responses': [
                    {
                        'status': 200,
                        'headers': {'Content-Type': 'application/json; charset=utf-8'},
                        'body': '[...]',    # the body exactly as the web service sent it, only anonymized
                    },
                ],
            },
        ],
    }

A request is answered with the responses recorded for its path and query parameters, in their recorded order,
repeating the last one once the others are used up. That covers both a request that fails before it succeeds, and the
same request made again by several tests. A request with no recorded response raises an `UnrecordedRequestError`,
failing the test instead of letting it go on without the data it asked for. A request recorded by several sessions of
the same API key, like the API key validation every session records, has to be answered the same by all of them.
"""

import collections
import dataclasses
import datetime
import email.message
import functools
import http
import io
import pathlib
import pickle
import typing
import urllib.error
import urllib.parse
import urllib.request
import urllib.response

from kaxanuk.data_curator.data_providers import financial_modeling_prep
from kaxanuk.data_curator.entities import Configuration
from kaxanuk.data_curator.services.http_client import (
    HttpClient,
    HttpRetryPolicy,
)


FREE_PLAN_API_KEY = 'kx-free-plan-test-key'
PAID_PLAN_API_KEY = 'kx-paid-plan-test-key'

# the anonymized company every plan's session recorded every data type of, and the dates of its recorded market data
HAPPY_PATH_SYMBOL = 'KXFM'
HAPPY_PATH_START_DATE = datetime.date(2020, 7, 1)
HAPPY_PATH_END_DATE = datetime.date(2021, 6, 30)

# the configurations of each period the sessions were recorded with, covering the recorded market data dates
ANNUAL_CONFIGURATION = Configuration(
    start_date=HAPPY_PATH_START_DATE,
    end_date=HAPPY_PATH_END_DATE,
    period='annual',
    identifiers=(
        HAPPY_PATH_SYMBOL,
    ),
    columns=(
        'm_close',
    ),
)
QUARTERLY_CONFIGURATION = Configuration(
    start_date=HAPPY_PATH_START_DATE,
    end_date=HAPPY_PATH_END_DATE,
    period='quarterly',
    identifiers=(
        HAPPY_PATH_SYMBOL,
    ),
    columns=(
        'm_close',
    ),
)

# the anonymized symbol of a company the free plan doesn't cover, and a symbol no company is listed under
FREE_PLAN_UNCOVERED_SYMBOL = 'KXTY.T'
UNKNOWN_SYMBOL = 'KXZZQ'

# the folder of the edge cases' sessions, inside this one
EDGE_CASE_SESSIONS_FOLDER_NAME = 'edge_cases'

type RecordedResponse = dict[str, typing.Any]
type RequestKey = tuple[
    str,
    tuple[tuple[str, str], ...],
]


@dataclasses.dataclass(
    frozen=True,
    kw_only=True,
    slots=True,
)
class EdgeCase:
    """
    A problem of the web service's data, recorded from a real company in a session of its own, or derived from one.

    Attributes
    ----------
    name
        The name of the problem, which its session is recorded and saved by
    symbol
        The anonymized symbol the company's data is recorded under
    """

    name: str
    symbol: str

    @property
    def session_file_name(self) -> str:
        """
        The name of the file of the edge case's session, inside this folder.

        Returns
        -------
        The file name, including its folder
        """
        return f"{EDGE_CASE_SESSIONS_FOLDER_NAME}/{self.name}_session.pkl"


# the edge cases, each named by the problem the provider has to handle, and recorded under its own symbol
ALL_NULL_FIELD = EdgeCase(
    name='all_null_field',
    symbol='KXNF',
)
DISCREPANT_FILINGS = EdgeCase(
    name='discrepant_filings',
    symbol='KXCD',
)
DUPLICATE_EX_DIVIDEND_DATES = EdgeCase(
    name='duplicate_ex_dividend_dates',
    symbol='KXDD',
)
DUPLICATE_FILINGS = EdgeCase(
    name='duplicate_filings',
    symbol='KXDF',
)
DUPLICATE_MARKET_DATES = EdgeCase(
    name='duplicate_market_dates',
    symbol='KXDM',
)
DUPLICATE_SPLIT_DATES = EdgeCase(
    name='duplicate_split_dates',
    symbol='KXDS',
)
EARLY_BALANCE_SHEETS = EdgeCase(
    name='early_balance_sheets',
    symbol='KXEB',
)
EARLY_FILING_DATES = EdgeCase(
    name='early_filing_dates',
    symbol='KXEF',
)
EMPTY_DIVIDEND_DATES = EdgeCase(
    name='empty_dividend_dates',
    symbol='KXED',
)
EMPTY_EX_DIVIDEND_DATE = EdgeCase(
    name='empty_ex_dividend_date',
    symbol='KXBD',
)
EMPTY_FILING_DATE = EdgeCase(
    name='empty_filing_date',
    symbol='KXBF',
)
EMPTY_INCOME_STATEMENTS = EdgeCase(
    name='empty_income_statements',
    symbol='KXEI',
)
EMPTY_MARKET_DATE = EdgeCase(
    name='empty_market_date',
    symbol='KXBM',
)
EMPTY_SPLIT_DATE = EdgeCase(
    name='empty_split_date',
    symbol='KXBS',
)
FREQUENCY_CHANGE = EdgeCase(
    name='frequency_change',
    symbol='KXFC.MX',
)
HALF_YEARLY_REPORTS = EdgeCase(
    name='half_yearly_reports',
    symbol='KXHY.AX',
)
INCONSISTENT_ADJUSTED_DIVIDENDS = EdgeCase(
    name='inconsistent_adjusted_dividends',
    symbol='KXAD',
)
IRREGULAR_FILINGS = EdgeCase(
    name='irregular_filings',
    symbol='KXIF',
)
LATE_DECLARED_DIVIDENDS = EdgeCase(
    name='late_declared_dividends',
    symbol='KXLD.AX',
)
LATE_INCOME_STATEMENT = EdgeCase(
    name='late_income_statement',
    symbol='KXLI',
)
MISMATCHED_FILING_DATES = EdgeCase(
    name='mismatched_filing_dates',
    symbol='KXMF',
)
MISMATCHED_PERIOD_ENDS = EdgeCase(
    name='mismatched_period_ends',
    symbol='KXMI',
)
MISSING_CASH_FLOW_STATEMENTS = EdgeCase(
    name='missing_cash_flow_statements',
    symbol='KXMC',
)
MISSING_FISCAL_PERIOD = EdgeCase(
    name='missing_fiscal_period',
    symbol='KXFP',
)
MISSING_INCOME_STATEMENT = EdgeCase(
    name='missing_income_statement',
    symbol='KXNI',
)
MIXED_TYPE_DIVIDENDS = EdgeCase(
    name='mixed_type_dividends',
    symbol='KXMT',
)
NEW_COMPANY_NULL_FILING_DATES = EdgeCase(
    name='new_company_null_filing_dates',
    symbol='KXNC.SS',
)
NULL_FILING_DATE = EdgeCase(
    name='null_filing_date',
    symbol='KXNL.PA',
)
NULL_MARKET_DATE = EdgeCase(
    name='null_market_date',
    symbol='KXNM',
)
NULL_OPTIONAL_STATEMENT_FILING_DATES = EdgeCase(
    name='null_optional_statement_filing_dates',
    symbol='KXNO',
)
PLACEHOLDER_FILING_DATES = EdgeCase(
    name='placeholder_filing_dates',
    symbol='KXPF.AX',
)
UNKNOWN_SYMBOL_EDGE_CASE = EdgeCase(
    name='unknown_symbol',
    symbol=UNKNOWN_SYMBOL,
)
EDGE_CASES = (
    ALL_NULL_FIELD,
    DISCREPANT_FILINGS,
    DUPLICATE_EX_DIVIDEND_DATES,
    DUPLICATE_FILINGS,
    DUPLICATE_MARKET_DATES,
    DUPLICATE_SPLIT_DATES,
    EARLY_BALANCE_SHEETS,
    EARLY_FILING_DATES,
    EMPTY_DIVIDEND_DATES,
    EMPTY_EX_DIVIDEND_DATE,
    EMPTY_FILING_DATE,
    EMPTY_INCOME_STATEMENTS,
    EMPTY_MARKET_DATE,
    EMPTY_SPLIT_DATE,
    FREQUENCY_CHANGE,
    HALF_YEARLY_REPORTS,
    INCONSISTENT_ADJUSTED_DIVIDENDS,
    IRREGULAR_FILINGS,
    LATE_DECLARED_DIVIDENDS,
    LATE_INCOME_STATEMENT,
    MISMATCHED_FILING_DATES,
    MISMATCHED_PERIOD_ENDS,
    MISSING_CASH_FLOW_STATEMENTS,
    MISSING_FISCAL_PERIOD,
    MISSING_INCOME_STATEMENT,
    MIXED_TYPE_DIVIDENDS,
    NEW_COMPANY_NULL_FILING_DATES,
    NULL_FILING_DATE,
    NULL_MARKET_DATE,
    NULL_OPTIONAL_STATEMENT_FILING_DATES,
    PLACEHOLDER_FILING_DATES,
    UNKNOWN_SYMBOL_EDGE_CASE,
)

# the recorded sessions each test API key is answered from, by their file names inside this folder
RECORDED_SESSION_FILE_NAMES = {
    FREE_PLAN_API_KEY: (
        'free_plan_session.pkl',
    ),
    PAID_PLAN_API_KEY: (
        'paid_plan_session.pkl',
        *(
            edge_case.session_file_name
            for edge_case in EDGE_CASES
        ),
    ),
}


class UnrecordedRequestError(AssertionError):
    """
    Raised for a request its session holds no response for, failing the test that made it.
    """


class RecordedHttpClient(HttpClient):
    """
    HTTP client answering each request from the session recorded for its API key, instead of from the network.

    It keeps the attempts of the retry policy it's given, but doesn't wait between them, so the tests of retried
    failures don't sleep.

    Attributes
    ----------
    received_requests
        The path and query parameters of every request received, in order, for the tests to check what was asked
    """

    def __init__(
        self,
        *,
        retry_policy: HttpRetryPolicy,
        **options: typing.Any,
    ):
        super().__init__(
            retry_policy=dataclasses.replace(
                retry_policy,
                wait_seconds=(0.0,) * len(retry_policy.wait_seconds),
                max_wait_seconds=0.0,
                rate_limit_wait_seconds=None,
                max_rate_limit_wait_seconds=None,
                jitter_seconds=0.0,
            ),
            **options,
        )
        self.received_requests: list[dict[str, typing.Any]] = []
        self._answered_request_counts: collections.Counter[RequestKey] = collections.Counter()

    @staticmethod
    def _build_response(
        url: str,
        recorded_response: RecordedResponse,
    ) -> urllib.response.addinfourl:
        """
        Build the response urllib would return for a recorded response, or raise the error it would raise.

        Parameters
        ----------
        url
            The requested URL
        recorded_response
            The recorded response

        Returns
        -------
        The open response, for a successful status

        Raises
        ------
        urllib.error.HTTPError
            For an error status, carrying the recorded response like urllib's
        """
        headers = email.message.Message()
        for (header_name, header_value) in recorded_response['headers'].items():
            headers[header_name] = header_value

        body = recorded_response['body'].encode('utf-8')
        status = recorded_response['status']
        if status >= http.HTTPStatus.BAD_REQUEST:
            reason = http.HTTPStatus(status).phrase

            raise urllib.error.HTTPError(
                url,
                status,
                reason,
                headers,
                io.BytesIO(body),
            )

        return urllib.response.addinfourl(
            io.BytesIO(body),
            headers,
            url,
            status,
        )

    def _open_request(
        self,
        request: urllib.request.Request,
        *,
        follow_redirects: bool,
    ) -> urllib.response.addinfourl:
        """
        Answer a request with the next response its session recorded for it.

        Parameters
        ----------
        request
            The request to answer
        follow_redirects
            Ignored, as the web service doesn't redirect

        Returns
        -------
        The open response, for a successful status

        Raises
        ------
        UnrecordedRequestError
            When no session is recorded for the request's API key, or its sessions hold no response for it
        urllib.error.HTTPError
            For an error status, carrying the recorded response like urllib's
        """
        url_parts = urllib.parse.urlsplit(request.full_url)
        params = dict(
            urllib.parse.parse_qsl(
                url_parts.query,
                keep_blank_values=True,
            )
        )
        self.received_requests.append({
            'path': url_parts.path,
            'params': params,
        })

        # urllib stores the header names capitalized
        api_key = request.get_header(
            financial_modeling_prep.FinancialModelingPrepClient.API_KEY_HEADER.capitalize()
        )
        session_file_names = RECORDED_SESSION_FILE_NAMES.get(api_key)
        if session_file_names is None:
            msg = f"No session is recorded for the API key of the request to {url_parts.path}"

            raise UnrecordedRequestError(msg)

        request_key = build_request_key(
            url_parts.path,
            params,
        )
        recorded_responses = load_recorded_sessions(session_file_names).get(request_key)
        if recorded_responses is None:
            msg = f"The {session_file_names} sessions hold no response for {url_parts.path} with {params}"

            raise UnrecordedRequestError(msg)

        answered_count = self._answered_request_counts[request_key]
        self._answered_request_counts[request_key] += 1
        recorded_response = recorded_responses[
            min(
                answered_count,
                len(recorded_responses) - 1,
            )
        ]

        return self._build_response(
            request.full_url,
            recorded_response,
        )


class FinancialModelingPrepClient(financial_modeling_prep.FinancialModelingPrepClient):
    """
    The production client, with its requests answered by a `RecordedHttpClient`.
    """

    _http_client_class = RecordedHttpClient


class FinancialModelingPrep(financial_modeling_prep.FinancialModelingPrep):
    """
    The production provider, with its requests answered from the recorded sessions.
    """

    _financial_modeling_prep_client = FinancialModelingPrepClient


def build_request_key(
    path: str,
    params: dict[str, str],
) -> RequestKey:
    """
    Build the key a request's recorded responses are looked up by, which ignores the order of its parameters.

    Parameters
    ----------
    path
        The path of the requested URL
    params
        The query parameters of the requested URL

    Returns
    -------
    The request's key
    """
    return (
        path,
        tuple(
            sorted(
                params.items()
            )
        ),
    )


@functools.cache
def load_recorded_session(
    file_name: str,
) -> dict[RequestKey, list[RecordedResponse]]:
    """
    Load a recorded session from this folder, as the responses recorded for each request.

    Parameters
    ----------
    file_name
        The name of the session's file

    Returns
    -------
    The responses recorded for each request, by the request's key
    """
    with (pathlib.Path(__file__).parent / file_name).open('rb') as session_file:
        session = pickle.load(session_file)     # noqa: S301  repository fixtures

    return {
        build_request_key(
            exchange['request']['path'],
            exchange['request']['params'],
        ): exchange['responses']
        for exchange in session['exchanges']
    }


@functools.cache
def load_recorded_sessions(
    file_names: tuple[str, ...],
) -> dict[RequestKey, list[RecordedResponse]]:
    """
    Load several recorded sessions from this folder, as the responses any of them recorded for each request.

    Parameters
    ----------
    file_names
        The names of the sessions' files

    Returns
    -------
    The responses recorded for each request, by the request's key

    Raises
    ------
    ValueError
        When the sessions recorded different responses for the same request
    """
    merged_responses: dict[RequestKey, list[RecordedResponse]] = {}
    for file_name in file_names:
        for (request_key, recorded_responses) in load_recorded_session(file_name).items():
            merged_recorded_responses = merged_responses.setdefault(
                request_key,
                recorded_responses,
            )
            if merged_recorded_responses != recorded_responses:
                msg = f"The {file_name} session recorded other responses than an earlier session for {request_key}"

                raise ValueError(msg)

    return merged_responses
