"""
HTTP client shared by the data providers that read web APIs.

It handles what every web API has in common: opening the connection, retrying the failures that may not happen
again, and translating the failed responses into the library's data provider exceptions. What a provider's API means
by its responses, like its pagination or its response envelopes, stays in that provider's own client, which
configures this one with:

* `HttpErrorRule` instances mapping failed responses to the exception to raise for them, by status code and
  optionally by body text, checked before the `DEFAULT_ERROR_RULES`.
* An `HttpRetryPolicy` saying how many times, and after how long, to retry a request.
* Optional readers for the error messages and the announced waits of the provider's failed responses.

Whether a request is retried depends only on the exception it raised: any `DataProviderRetryableError` is retried, and
any `DataProviderNonRetryableError` is raised on the spot, so a provider can add its own exceptions under either one.

The requested URLs are never logged nor put in error messages, as they can hold API keys.
"""

import dataclasses
import datetime
import email.message
import email.utils
import http
import http.client
import logging
import random
import re
import ssl
import time
import typing
import urllib.error
import urllib.parse
import urllib.request

from kaxanuk.data_curator.exceptions import (
    DataProviderApiError,
    DataProviderAuthenticationError,
    DataProviderAuthorizationError,
    DataProviderConnectionError,
    DataProviderFatalError,
    DataProviderPaymentError,
    DataProviderRateLimitError,
    DataProviderRetryableError,
    DataProviderServerError,
    PassedArgumentError,
)


MAX_ERROR_MESSAGE_LENGTH: typing.Final = 500    # characters of a failed response's body quoted in its error

RETRY_AFTER_HEADER: typing.Final = 'Retry-After'
SUPPORTED_URL_SCHEMES: typing.Final = frozenset({
    'http',
    'https',
})


@dataclasses.dataclass(
    frozen=True,
    kw_only=True,
    slots=True,
)
class HttpResponse:
    """
    A response received from a web API, whether successful or not.

    Parameters
    ----------
    status
        The HTTP status code
    headers
        The response headers, which are looked up case-insensitively
    body
        The raw response body
    """

    status: int
    headers: email.message.Message
    body: bytes

    @property
    def text(self) -> str:
        """
        Return the body decoded as UTF-8, replacing any bytes that can't be decoded.

        Returns
        -------
        The decoded body
        """
        return self.body.decode(
            'utf-8',
            errors='replace',
        )


@dataclasses.dataclass(
    frozen=True,
    kw_only=True,
    slots=True,
)
class HttpErrorRule:
    """
    Maps the failed responses it matches to the exception raised for them.

    Parameters
    ----------
    status_codes
        The status codes the rule matches, like ``frozenset({402})`` or ``range(400, 500)``
    error_class
        The exception raised for the responses the rule matches, built with their status code and error message.
        Whether the request is retried depends on it: a `DataProviderRetryableError` is retried, and also receives
        the wait the response announced as its ``retry_after`` keyword argument
    body_pattern
        A regular expression the response body has to contain for the rule to match, or None to match any body
    """

    status_codes: typing.Container[int]
    error_class: type[DataProviderApiError]
    body_pattern: re.Pattern[str] | None = None

    def matches(
        self,
        response: HttpResponse,
    ) -> bool:
        """
        Return whether the rule applies to a failed response.

        Parameters
        ----------
        response
            The failed response

        Returns
        -------
        Whether its status code, and its body if the rule has a pattern, match the rule
        """
        return (
            response.status in self.status_codes
            and (
                self.body_pattern is None
                or self.body_pattern.search(response.text) is not None
            )
        )


# Checked in order after a client's own rules; a response no rule matches raises a DataProviderFatalError
DEFAULT_ERROR_RULES: typing.Final[tuple[HttpErrorRule, ...]] = (
    HttpErrorRule(
        status_codes=frozenset({http.HTTPStatus.UNAUTHORIZED}),
        error_class=DataProviderAuthenticationError,
    ),
    HttpErrorRule(
        status_codes=frozenset({http.HTTPStatus.PAYMENT_REQUIRED}),
        error_class=DataProviderPaymentError,
    ),
    HttpErrorRule(
        status_codes=frozenset({http.HTTPStatus.FORBIDDEN}),
        error_class=DataProviderAuthorizationError,
    ),
    HttpErrorRule(
        status_codes=frozenset({http.HTTPStatus.REQUEST_TIMEOUT}),
        error_class=DataProviderServerError,
    ),
    HttpErrorRule(
        status_codes=frozenset({http.HTTPStatus.TOO_MANY_REQUESTS}),
        error_class=DataProviderRateLimitError,
    ),
    HttpErrorRule(
        status_codes=range(
            http.HTTPStatus.INTERNAL_SERVER_ERROR,
            600,
        ),
        error_class=DataProviderServerError,
    ),
    HttpErrorRule(
        status_codes=range(
            http.HTTPStatus.BAD_REQUEST,
            http.HTTPStatus.INTERNAL_SERVER_ERROR,
        ),
        error_class=DataProviderFatalError,
    ),
)


@dataclasses.dataclass(
    frozen=True,
    kw_only=True,
    slots=True,
)
class HttpRetryPolicy:
    """
    How many times, and after how long, to retry a request that raised a `DataProviderRetryableError`.

    Parameters
    ----------
    wait_seconds
        The seconds to wait before each retry, so its length is the number of retries
    max_wait_seconds
        The most seconds to wait when the failed response announces how long to wait
    rate_limit_wait_seconds
        The seconds to wait before each retry of a rate limited request whose response doesn't announce how long to
        wait, or None to use `wait_seconds`. Rate limits are counted over time windows, which take longer to reset
        than most failures take to clear
    max_rate_limit_wait_seconds
        The most seconds to wait when a rate limited request's response announces how long to wait, or None to use
        `max_wait_seconds`
    jitter_seconds
        The most random seconds added to each wait, which keeps parallel runs from retrying all at once
    """

    wait_seconds: tuple[float, ...]
    max_wait_seconds: float
    rate_limit_wait_seconds: tuple[float, ...] | None = None
    max_rate_limit_wait_seconds: float | None = None
    jitter_seconds: float = 0.0

    @property
    def max_attempts(self) -> int:
        """
        Return the most times a request is attempted, counting its first attempt.

        Returns
        -------
        The number of retries plus one
        """
        return len(self.wait_seconds) + 1

    def calculate_wait_seconds(
        self,
        attempt_number: int,
        error: DataProviderRetryableError,
    ) -> float:
        """
        Return how long to wait before retrying a failed attempt.

        The wait the failed response announced is respected up to its maximum; without one, the wait comes from the
        schedule for the error.

        Parameters
        ----------
        attempt_number
            The number of the attempt that failed, starting at 1
        error
            The error that attempt raised

        Returns
        -------
        The number of seconds to wait, jitter included
        """
        is_rate_limited = isinstance(error, DataProviderRateLimitError)
        if error.retry_after is not None:
            max_wait_seconds = (
                self.max_rate_limit_wait_seconds
                if (
                    is_rate_limited
                    and self.max_rate_limit_wait_seconds is not None
                )
                else self.max_wait_seconds
            )
            base_wait_seconds = min(
                error.retry_after,
                max_wait_seconds,
            )
        else:
            wait_schedule = (
                self.rate_limit_wait_seconds
                if (
                    is_rate_limited
                    and self.rate_limit_wait_seconds is not None
                )
                else self.wait_seconds
            )
            schedule_position = min(
                attempt_number,
                len(wait_schedule),
            ) - 1
            base_wait_seconds = wait_schedule[schedule_position]

        jitter_seconds = random.uniform(    # noqa: S311  not cryptographic
            0,
            self.jitter_seconds,
        )

        return base_wait_seconds + jitter_seconds


class HttpClient:
    """
    Client for web APIs, retrying the failures that may not happen again and raising the rest as exceptions.

    Parameters
    ----------
    retry_policy
        How many times, and after how long, to retry a request that raised a `DataProviderRetryableError`
    error_rules
        The provider's own rules mapping failed responses to exceptions, checked in order before the
        `DEFAULT_ERROR_RULES`
    error_message_reader
        Returns the error message of a failed response, put in the exception raised for it.
        `read_error_body_text` when None
    announced_wait_reader
        Returns the seconds a failed response asks to wait before retrying, or None if it doesn't say.
        `read_retry_after_header` when None
    timeout_seconds
        The seconds to wait for the server to accept the connection, or to send more data, before failing the attempt
    """

    DEFAULT_TIMEOUT_SECONDS = 60.0

    _ssl_context: ssl.SSLContext | None = None

    def __init__(
        self,
        *,
        retry_policy: HttpRetryPolicy,
        error_rules: typing.Sequence[HttpErrorRule] = (),
        error_message_reader: typing.Callable[[HttpResponse], str] | None = None,
        announced_wait_reader: typing.Callable[[HttpResponse], float | None] | None = None,
        timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
    ):
        self.retry_policy = retry_policy
        self.error_rules: tuple[HttpErrorRule, ...] = (
            *error_rules,
            *DEFAULT_ERROR_RULES,
        )
        self.timeout_seconds = timeout_seconds
        self._error_message_reader = (
            error_message_reader
            if error_message_reader is not None
            else self.read_error_body_text
        )
        self._announced_wait_reader = (
            announced_wait_reader
            if announced_wait_reader is not None
            else self.read_retry_after_header
        )

        # each opener gets its own handlers, as a handler keeps a reference to the opener it's added to
        self._redirecting_opener = urllib.request.build_opener(
            urllib.request.HTTPSHandler(
                context=self._load_ssl_context()
            )
        )
        self._non_redirecting_opener = urllib.request.build_opener(
            urllib.request.HTTPSHandler(
                context=self._load_ssl_context()
            ),
            _NoRedirectHandler,
        )

    @staticmethod
    def build_url(
        base_url: str,
        params: typing.Mapping[str, str],
        *,
        safe_characters: str = '',
    ) -> str:
        """
        Append query parameters to a URL, percent-encoding their keys and values.

        Parameters
        ----------
        base_url
            The URL without its query
        params
            The query parameters
        safe_characters
            Characters left unencoded, like the comma of a comma-separated list of values

        Returns
        -------
        The URL with its query, or `base_url` as is if there are no parameters
        """
        if len(params) < 1:

            return base_url

        query = urllib.parse.urlencode(
            params,
            safe=safe_characters,
            quote_via=urllib.parse.quote,
        )

        return f'{base_url}?{query}'

    def get(
        self,
        url: str,
        *,
        request_label: str,
        headers: typing.Mapping[str, str] | None = None,
        follow_redirects: bool = True,
    ) -> HttpResponse:
        """
        Request a URL with the GET method, retrying the attempts that fail with a `DataProviderRetryableError`.

        Parameters
        ----------
        url
            The full URL to request, which is never logged nor put in error messages, as it can hold an API key
        request_label
            Describes the request in logs and error messages, like ``Sharadar table stocks``
        headers
            Any headers to send, like an API key
        follow_redirects
            Whether to follow redirects; if not, a redirect is returned as the response

        Returns
        -------
        The successful response, or the redirect when not following them

        Raises
        ------
        DataProviderNonRetryableError
            On the first attempt that fails with one
        DataProviderRetryableError
            When every attempt failed, raising the error of the last one
        PassedArgumentError
            When the URL's scheme is not HTTP or HTTPS
        """
        url_scheme = urllib.parse.urlsplit(url).scheme
        if url_scheme not in SUPPORTED_URL_SCHEMES:
            msg = f"{request_label} can't be requested through a URL with the unsupported scheme '{url_scheme}'"

            raise PassedArgumentError(msg)

        for attempt_number in range(1, self.retry_policy.max_attempts):
            try:

                return self._request_once(
                    url,
                    request_label=request_label,
                    headers=headers,
                    follow_redirects=follow_redirects,
                )
            except DataProviderRetryableError as error:
                wait_seconds = self.retry_policy.calculate_wait_seconds(
                    attempt_number,
                    error,
                )
                msg = " ".join([
                    f"{request_label} request failed ({error}),",
                    f"retrying in {wait_seconds:.1f}s",
                    f"(attempt {attempt_number}/{self.retry_policy.max_attempts})",
                ])
                logging.getLogger(__name__).warning(msg)
                time.sleep(wait_seconds)

        # the last attempt raises whatever it fails with

        return self._request_once(
            url,
            request_label=request_label,
            headers=headers,
            follow_redirects=follow_redirects,
        )

    @staticmethod
    def read_error_body_text(
        response: HttpResponse,
    ) -> str:
        """
        Return the body of a failed response as its error message, on a single line and shortened if too long.

        Parameters
        ----------
        response
            The failed response

        Returns
        -------
        The body's text, or a description of the status if the body is empty
        """
        single_line_text = " ".join(
            response.text.split()
        )
        if len(single_line_text) < 1:
            # Empty body response

            return f"HTTP status {response.status} with an empty body"

        if len(single_line_text) > MAX_ERROR_MESSAGE_LENGTH:
            # Overly long body response

            return f"{single_line_text[:MAX_ERROR_MESSAGE_LENGTH]}..."

        return single_line_text

    @staticmethod
    def read_retry_after_header(
        response: HttpResponse,
    ) -> float | None:
        """
        Return the seconds a failed response's ``Retry-After`` header asks to wait, given in seconds or as a date.

        Parameters
        ----------
        response
            The failed response

        Returns
        -------
        The seconds to wait, or None when the header is missing or can't be read
        """
        retry_after = response.headers.get(RETRY_AFTER_HEADER)
        if retry_after is None:

            return None

        retry_after_value = retry_after.strip()
        if re.fullmatch(r'\d+(\.\d+)?', retry_after_value) is not None:

            return float(retry_after_value)

        try:
            retry_date = email.utils.parsedate_to_datetime(retry_after_value)
        except (
            TypeError,
            ValueError,
        ):

            return None

        # HTTP dates are always in GMT, but a date without its zone is read as naive
        retry_date_utc = (
            retry_date
            if retry_date.tzinfo is not None
            else retry_date.replace(tzinfo=datetime.UTC)
        )
        seconds_until_retry_date = (
            retry_date_utc - datetime.datetime.now(tz=datetime.UTC)
        ).total_seconds()

        return max(
            seconds_until_retry_date,
            0.0,
        )

    def _build_error(
        self,
        response: HttpResponse,
        request_label: str,
    ) -> DataProviderApiError:
        """
        Build the exception for a failed response, from the first error rule it matches.

        Parameters
        ----------
        response
            The failed response
        request_label
            Describes the request in the error message

        Returns
        -------
        The exception to raise for the response
        """
        error_class = next(
            (
                error_rule.error_class
                for error_rule in self.error_rules
                if error_rule.matches(response)
            ),
            DataProviderFatalError,
        )
        msg = f"{request_label}: {self._error_message_reader(response)}"
        if issubclass(error_class, DataProviderRetryableError):

            return error_class(
                response.status,
                msg,
                retry_after=self._announced_wait_reader(response),
            )

        return error_class(
            response.status,
            msg,
        )

    def _open_request(
        self,
        request: urllib.request.Request,
        *,
        follow_redirects: bool,
    ) -> http.client.HTTPResponse:
        """
        Open a request, through the opener that follows redirects or the one that doesn't.

        The only place that reaches the network, so tests can replace it alone.

        Parameters
        ----------
        request
            The request to open
        follow_redirects
            Whether to follow redirects

        Returns
        -------
        The open response, to be used as a context manager

        Raises
        ------
        urllib.error.HTTPError
            When the response has an error status, or is a redirect that isn't followed
        """
        opener = (
            self._redirecting_opener
            if follow_redirects
            else self._non_redirecting_opener
        )

        return opener.open(
            request,
            timeout=self.timeout_seconds,
        )

    def _request_once(
        self,
        url: str,
        *,
        request_label: str,
        headers: typing.Mapping[str, str] | None,
        follow_redirects: bool,
    ) -> HttpResponse:
        """
        Make a single attempt at a request, raising its failure as the data provider exception it maps to.

        Parameters
        ----------
        url
            The full URL to request
        request_label
            Describes the request in error messages
        headers
            Any headers to send
        follow_redirects
            Whether to follow redirects; if not, a redirect is returned as the response

        Returns
        -------
        The successful response, or the redirect when not following them

        Raises
        ------
        DataProviderApiError
            The subclass the failed response maps to, or a `DataProviderConnectionError` when no response arrived
        """
        request = urllib.request.Request(   # noqa: S310    the scheme is checked by get
            url,
            headers=dict(headers) if headers is not None else {},
        )

        try:
            with self._open_request(
                request,
                follow_redirects=follow_redirects,
            ) as http_response:

                return HttpResponse(
                    status=http_response.status,
                    headers=http_response.headers,
                    body=http_response.read(),
                )
        except urllib.error.HTTPError as http_error:
            # caught before OSError, which it subclasses
            failed_response = HttpResponse(
                status=http_error.code,
                headers=http_error.headers,
                body=self._read_error_body(http_error),
            )
            is_redirect = (
                http.HTTPStatus.MULTIPLE_CHOICES
                <= http_error.code
                < http.HTTPStatus.BAD_REQUEST
            )
            if (
                is_redirect
                and not follow_redirects
            ):

                return failed_response

            error = self._build_error(
                failed_response,
                request_label,
            )

            raise error from http_error
        except (
            http.client.HTTPException,
            OSError,
        ) as connection_error:
            # OSError also covers timeouts, and the resets and TLS errors raised while reading the body
            msg = f"{request_label}: {connection_error}"

            raise DataProviderConnectionError(None, msg) from connection_error

    @classmethod
    def _load_ssl_context(cls) -> ssl.SSLContext:
        """
        Load the SSL context shared by every client, which verifies the server's certificate and hostname.

        Returns
        -------
        The loaded SSL context
        """
        if cls._ssl_context is None:
            cls._ssl_context = ssl.create_default_context()

        return cls._ssl_context

    @staticmethod
    def _read_error_body(
        http_error: urllib.error.HTTPError,
    ) -> bytes:
        """
        Read the body of a failed response, which can be lost if the connection drops while reading it.

        Parameters
        ----------
        http_error
            The error raised for the failed response

        Returns
        -------
        The body, or an empty one if it couldn't be read
        """
        try:

            return http_error.read()
        except (
            http.client.HTTPException,
            OSError,
        ):
            # the status still tells what failed

            return b''


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """
    Redirect handler that surfaces a redirect as an HTTP error, instead of following it.
    """

    def redirect_request(
        self,
        request: urllib.request.Request,
        response_file: typing.IO[bytes],
        status_code: int,
        reason: str,
        headers: email.message.Message,
        new_url: str,
    ) -> None:
        """
        Refuse to build the redirected request, so the redirect is raised as an HTTP error.

        Parameters
        ----------
        request
            The request that was redirected
        response_file
            The redirect response's body
        status_code
            The redirect's status code
        reason
            The redirect's reason phrase
        headers
            The redirect's headers
        new_url
            The URL it redirects to

        Returns
        -------
        None, which makes urllib raise the redirect as an HTTP error
        """
