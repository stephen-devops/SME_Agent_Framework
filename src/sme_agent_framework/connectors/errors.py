"""Errors raised by connectors, real or fake (Impl. Ch. 6, 14).

A semantic failure (invoice not found, payment rejected) is not an exception: the connector
returns ``ToolResult(status="failed")`` and no effect happened.
"""

from __future__ import annotations


class ConnectorError(Exception):
    """Base class for connector errors."""


class ConnectorTimeout(ConnectorError):
    """No response arrived. The effect may or may not have happened.

    Raised identically whether the timeout came before or after the vendor committed, so the
    executor cannot tell the difference: it must record UNKNOWN and reconcile (Impl. Ch. 8, 14).
    """


class UnsupportedCall(ConnectorError):
    """The connector has no such action, or was given the wrong argument type.

    Fakes raise this rather than quietly succeeding (Design v3.1 Section 5.3).
    """
