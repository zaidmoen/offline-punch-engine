"""Error classification shared by the write path, the read path and the HTTP layer.

Clients only need to know one thing about a failure: retry later, or stop and get help.
Infrastructure exceptions are mapped once, here, to that decision.
"""
from __future__ import annotations

from botocore.exceptions import (ClientError, ConnectionClosedError, ConnectTimeoutError, EndpointConnectionError,
                                 ReadTimeoutError)

THROTTLING_CODES = frozenset({
    "ProvisionedThroughputExceededException", "ThrottlingException", "RequestLimitExceeded",
    "LimitExceededException", "TransactionInProgressException",
})
UNAVAILABLE_CODES = frozenset({"InternalServerError", "ServiceUnavailable", "InternalFailure"})


class BackendUnavailable(Exception):
    """The authoritative store cannot be used right now. Safe to retry with the same op_id."""

    def __init__(self, kind: str, retry_after_seconds: int = 2):
        super().__init__(kind)
        self.kind = kind
        self.retry_after_seconds = retry_after_seconds


def classify(exc: BaseException) -> BackendUnavailable | None:
    """Return a BackendUnavailable for transient infrastructure failures, None for everything else."""
    if isinstance(exc, BackendUnavailable):
        return exc
    if isinstance(exc, ClientError):
        code = exc.response.get("Error", {}).get("Code", "")
        if code in THROTTLING_CODES:
            return BackendUnavailable("throttled", retry_after_seconds=1)
        if code in UNAVAILABLE_CODES:
            return BackendUnavailable("unavailable")
        return None
    if isinstance(exc, (EndpointConnectionError, ConnectTimeoutError, ReadTimeoutError, ConnectionClosedError)):
        return BackendUnavailable("unreachable")
    return None
