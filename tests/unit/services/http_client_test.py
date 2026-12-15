import email.message
import io
import json
import urllib.error

import pytest

from kaxanuk.data_curator.exceptions import (
    DataProviderAuthenticationError,
    DataProviderRateLimitError,
)
from kaxanuk.data_curator.services.http_client import (
    HttpClient,
    HttpRetryPolicy,
)


NO_WAIT_RETRY_POLICY = HttpRetryPolicy(
    wait_seconds=(0.0, 0.0),
    max_wait_seconds=0.0,
)


class _OpenResponse(io.BytesIO):
    """A successful open response, as the client's openers return them."""

    def __init__(self, body: bytes):
        super().__init__(body)
        self.status = 200
        self.headers = email.message.Message()


class _DroppedConnectionResponse(_OpenResponse):
    """A response whose connection the server drops while its body is being read."""

    def read(self, *_arguments):
        raise ConnectionResetError(10054, 'An existing connection was forcibly closed by the remote host')


class _ScriptedHttpClient(HttpClient):
    """Answers each attempt with the next of its scripted outcomes, raising it if it's an exception."""

    def __init__(self, outcomes):
        super().__init__(retry_policy=NO_WAIT_RETRY_POLICY)
        self.outcomes = list(outcomes)
        self.attempt_count = 0

    def _open_request(self, _request, *, follow_redirects):
        self.attempt_count += 1
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):

            raise outcome

        return outcome


class TestGet:
    def test_a_connection_dropped_while_reading_is_retried(self) -> None:
        client = _ScriptedHttpClient([
            _DroppedConnectionResponse(b''),
            _OpenResponse(
                json.dumps({'data': []}).encode('utf-8')
            ),
        ])

        result = client.get(
            'https://example.test',
            request_label='Test request',
        )

        assert result.text == '{"data": []}'

    def test_a_rejected_key_is_not_retried(self) -> None:
        rejection = urllib.error.HTTPError(
            'https://example.test',
            401,
            'Unauthorized',
            email.message.Message(),
            io.BytesIO(b'{}'),
        )
        client = _ScriptedHttpClient([
            rejection,
            rejection,
            rejection,
        ])

        with pytest.raises(DataProviderAuthenticationError):
            client.get(
                'https://example.test',
                request_label='Test request',
            )

        assert client.attempt_count == 1


class TestCalculateWaitSeconds:
    def test_a_throttled_request_waits_for_the_announced_reset(self) -> None:
        retry_policy = HttpRetryPolicy(
            wait_seconds=(5.0,),
            max_wait_seconds=120.0,
            max_rate_limit_wait_seconds=960.0,
            jitter_seconds=5.0,
        )
        error = DataProviderRateLimitError(429, 'Rate limited', retry_after=300.0)

        result = retry_policy.calculate_wait_seconds(1, error)

        assert 300.0 <= result <= 300.0 + retry_policy.jitter_seconds
