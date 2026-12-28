"""Server client for Alopex, shaped like the embedded ``Database`` API.

``RemoteDatabase`` talks to a running ``alopex-server`` over its HTTP ``/sql``
endpoint while returning exactly what ``alopex.Database`` returns for the same
statement: ``list[dict[str, Any]]`` for SELECT (in column order), ``int`` for
DML, ``None`` for DDL.

Design decisions (issue #182, v0.8.8):

D1  Pure Python on top of :mod:`http.client`.  The client adds no dependency and
    keeps network stacks (tokio/hyper/rustls) out of the abi3 wheel that
    ``alopex-py-release.yml`` builds for three operating systems.
D2  ``?`` placeholder expansion is *not* reimplemented here.  It calls the
    embedded binder exported as ``_alopex._bind_sql_params``, so quoting,
    comment handling, NUL rejection, and literal rendering cannot drift between
    the two surfaces (a drift here would be an injection-shaped defect).
D5  The server returns ``SqlValue`` in serde's externally tagged form
    (``"Null"``, ``{"BigInt": 6}``, ...).  This client also sends
    ``Alopex-Sql-Values: scalar`` and, when the body says ``"values": "scalar"``,
    accepts bare JSON scalars for the declared column type.  Unwrapping lives in
    exactly one place (:func:`_unwrap_sql_value`) and refuses unknown tags
    instead of passing them through silently.
D6  The three-way return shape is decided from the flattened response fields in
    the same order as ``alopex-cli``: non-empty ``columns`` wins, then
    ``affected_rows``, then ``None``.
D11 Server error codes are forwarded verbatim onto ``AlopexError.code`` so the
    same invalid statement reports the same stable code on both surfaces.
D13 Requests are never resent.  ``/sql`` is not idempotent, so only a connection
    that failed before a single byte was written may be retried, and only when
    ``retries`` is set above its default of ``0``.
D17 Non-finite floats arrive as JSON ``null`` (serde_json cannot encode them) and
    are rejected rather than silently turned into ``NaN``.
D19 ``Float`` (f32) values are re-narrowed through IEEE-754 binary32 before being
    widened to a Python float.  serde_json writes the shortest text that
    round-trips as f32, so narrowing recovers the exact f32 the server held and
    the widened result matches the embedded ``f64::from(f32)`` bit for bit.
D21 A session outlives its Python handle unless the client ends it, so
    ``RemoteTransaction`` gets a finalizer and ``RemoteDatabase.close()`` rolls
    back every still-active session it opened — the remote form of
    ``PyTransaction::drop``.
D22 ``status["stream_effect"]`` reports the embedded value for the equivalent
    session state (``"committable"`` while active) instead of a constant.
D23 Blank SQL returns ``None`` without a request, matching the embedded
    surface, which returns ``None`` rather than raising.
"""

from __future__ import annotations

import ipaddress
import json
import socket
import struct
import threading
import time
import uuid
import weakref
from http import client as _http_client
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple, Union
from urllib.parse import urlsplit
from urllib.request import url2pathname

from ._alopex import AlopexError as AlopexError
from ._alopex import _bind_sql_params
from ._alopex import types as _types

TxnMode = _types.TxnMode

#: Connection could not be established (DNS, refused, TLS handshake, reset).
ERROR_CONNECT_FAILED = "ALOPEX-PY201"
#: Client-side deadline expired before the server answered.
ERROR_TIMEOUT = "ALOPEX-PY202"
#: The peer did not speak the documented protocol (non-JSON body, unknown
#: ``SqlValue`` tag, row/column arity mismatch, non-finite float placeholder).
ERROR_PROTOCOL = "ALOPEX-PY203"
#: The embedded API has no equivalent on the server.
ERROR_UNSUPPORTED = "ALOPEX-PY204"
#: The connection target is not a target this client can use.
ERROR_INVALID_TARGET = "ALOPEX-PY205"
#: Operating a closed handle. Deliberately the same code and message the
#: embedded bindings use, so closed-handle errors look identical (D12).
ERROR_CLOSED = "ALOPEX-PY999"

#: Client codes this module can raise. ``alopex.ALOPEX_ERROR_CODES`` must be a
#: superset; ``tests/test_compatibility_contract.py`` asserts that.
CLIENT_ERROR_CODES = (
    ERROR_CONNECT_FAILED,
    ERROR_TIMEOUT,
    ERROR_PROTOCOL,
    ERROR_UNSUPPORTED,
    ERROR_INVALID_TARGET,
)

#: Twice the server's own ``query_timeout`` default (30s) so the server's
#: classified ``QUERY_TIMEOUT`` wins the race instead of a bare socket timeout
#: (D14).
DEFAULT_TIMEOUT = 60.0

#: Reconnect before sending when the pooled connection has been idle this long,
#: rather than resending a request that a half-closed keep-alive ate (D13).
DEFAULT_IDLE_RECONNECT_SECONDS = 5.0

#: ``SqlValue`` variants in serde's externally tagged encoding. Mirrors
#: ``crates/alopex-sql/src/storage/value.rs``; ``Null`` is a unit variant and
#: therefore arrives as the bare JSON string ``"Null"``.
_SQL_VALUE_TAGS = frozenset(
    (
        "Integer",
        "BigInt",
        "Float",
        "Double",
        "Text",
        "Blob",
        "Boolean",
        "Timestamp",
        "Vector",
    )
)

# These exact JSON payload types need no conversion. Subclasses and other
# payload types still go through the full validation below; in particular bool
# must never pass as Integer, nor an int remain an int for Double.
_SQL_PASSTHROUGH_TYPES = {
    "Integer": int,
    "BigInt": int,
    "Timestamp": int,
    "Boolean": bool,
    "Text": str,
    "Double": float,
}

SqlResult = Union[List[Dict[str, Any]], int, None]


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------


def _alopex_error(code: str, message: str, **attrs: Any) -> AlopexError:
    error = AlopexError(message)
    error.code = code
    for name, value in attrs.items():
        setattr(error, name, value)
    return error


def _protocol_error(message: str) -> AlopexError:
    return _alopex_error(ERROR_PROTOCOL, message)


def _closed_error() -> AlopexError:
    # Same message and code the embedded bindings raise for a closed handle.
    return _alopex_error(ERROR_CLOSED, "database is closed")


def _unsupported(operation: str, reason: str) -> NotImplementedError:
    error = NotImplementedError(
        f"{operation} has no equivalent on the Alopex server: {reason}"
    )
    error.code = ERROR_UNSUPPORTED  # type: ignore[attr-defined]
    return error


def _invalid_target(message: str) -> ValueError:
    error = ValueError(message)
    error.code = ERROR_INVALID_TARGET  # type: ignore[attr-defined]
    return error


_STREAM_REASON = (
    "the server's JSONL stream carries no column metadata "
    "(crates/alopex-server/src/http/sql.rs::StreamItem is {row, error, done}), "
    "so it cannot yield the dicts the embedded stream API promises; "
    "stream APIs stay embedded-local in v0.8"
)
_HNSW_REASON = (
    "the server's /hnsw endpoints take neither HnswConfig (m, ef_construction) "
    "nor ef_search and never return HnswStats alongside results, so the embedded "
    "signature cannot be honoured"
)
_KV_REASON = (
    "the server's /kv/txn/* endpoints use a transaction id space of their own, "
    "separate from SQL sessions; mixing both into one RemoteTransaction would "
    "misreport which transaction the operation joined"
)
_SAVEPOINT_REASON = (
    "the server session API exposes no savepoint action, so this local-only "
    "transaction operation cannot be represented without changing the session contract"
)
_PREPARED_REASON = (
    "the server session API exposes no prepared-statement handle or batch execution "
    "contract, so this embedded transaction operation cannot be represented remotely"
)
_LOCAL_ONLY_REASON = "it reports process-local engine state that a remote server does not expose for its caller"
_CONSTRUCTOR_REASON = (
    "the server client is constructed from a URL; use alopex.connect(url) or "
    "RemoteDatabase.connect(url)"
)


# ---------------------------------------------------------------------------
# Wire value normalization (D5 / D17 / D19)
# ---------------------------------------------------------------------------


def _narrow_to_f32(value: float) -> float:
    """Round-trip through IEEE-754 binary32 (see D19)."""
    try:
        return float(struct.unpack("<f", struct.pack("<f", value))[0])
    except (OverflowError, struct.error) as exc:  # pragma: no cover - guard
        raise _protocol_error(
            f"FLOAT value is out of binary32 range: {value!r} ({exc})"
        ) from exc


def _unwrap_sql_value(value: Any, type_name: Optional[str] = None) -> Any:
    """Turn one ``SqlValue`` into the embedded Python value.

    ``type_name`` is set only for a ``values: scalar`` cell. Tagged objects and
    the unit variant ``"Null"`` keep the previous meaning when it is omitted.
    """
    if isinstance(value, dict):
        return _unwrap_tagged_sql_value(value)
    if value is None:
        return None
    if type_name is not None:
        return _unwrap_declared_scalar(value, type_name)
    if isinstance(value, str):
        if value == "Null":
            return None
        raise _protocol_error(
            f"unknown SqlValue unit variant: {value!r} "
            "(the wire form is 'Null' or a single-key object)"
        )
    raise _protocol_error(
        f"invalid SqlValue wire form: {type(value).__name__} ({value!r})"
    )


def _unwrap_tagged_sql_value(value: Mapping[str, Any]) -> Any:
    if len(value) != 1:
        raise _protocol_error(f"SqlValue is not a single-key object: {value!r}")
    ((tag, inner),) = value.items()
    if type(inner) is _SQL_PASSTHROUGH_TYPES.get(tag):
        return inner
    if tag not in _SQL_VALUE_TAGS:
        raise _protocol_error(
            f"unknown SqlValue tag: {tag!r} ({value!r}). When alopex-sql gains a "
            "variant, update _SQL_VALUE_TAGS in alopex/remote.py."
        )
    if tag in ("Integer", "BigInt", "Timestamp"):
        if not isinstance(inner, int) or isinstance(inner, bool):
            raise _protocol_error(f"{tag} payload is not an integer: {inner!r}")
        return inner
    if tag == "Boolean":
        if not isinstance(inner, bool):
            raise _protocol_error(f"Boolean payload is not a bool: {inner!r}")
        return inner
    if tag == "Text":
        if not isinstance(inner, str):
            raise _protocol_error(f"Text payload is not a string: {inner!r}")
        return inner
    if tag in ("Float", "Double"):
        number = _require_finite_number(tag, inner)
        return _narrow_to_f32(number) if tag == "Float" else number
    if tag == "Blob":
        if not isinstance(inner, list) or any(
            not isinstance(b, int) or isinstance(b, bool) or not 0 <= b <= 255
            for b in inner
        ):
            raise _protocol_error(f"Blob payload is not a byte list: {inner!r}")
        return bytes(inner)
    # Vector
    if not isinstance(inner, list):
        raise _protocol_error(f"Vector payload is not a list: {inner!r}")
    return [_narrow_to_f32(_require_finite_number("Vector", item)) for item in inner]


def _scalar_kind(type_name: Optional[str]) -> Optional[str]:
    """Column kind once per result, not once per cell."""
    if not isinstance(type_name, str):
        return None
    kind = type_name.split("(", 1)[0].strip().upper()
    if kind == "DOUBLE PRECISION":
        return "DOUBLE"
    return kind


def _unwrap_declared_scalar(value: Any, type_name: str) -> Any:
    """Accept one bare JSON scalar for a column type declared by the server."""
    kind = _scalar_kind(type_name)
    if kind is None:
        raise _protocol_error(f"bare SQL value is not valid for {type_name}: {value!r}")
    return _unwrap_scalar_kind(value, type_name, kind)


def _unwrap_scalar_kind(value: Any, type_name: str, kind: str) -> Any:
    """Accept one scalar-mode cell whose column kind was already parsed.

    Null, boolean, integer, bigint, float, double, and text arrive as bare
    JSON. Timestamp, blob, vector, and the other structured variants stay
    tagged objects, and SQL NULL arrives as JSON null.
    """
    if value is None:
        return None
    if isinstance(value, dict):
        return _unwrap_tagged_sql_value(value)
    if kind in ("INTEGER", "BIGINT", "TIMESTAMP"):
        if isinstance(value, bool) or not isinstance(value, int):
            raise _protocol_error(
                f"{type_name} scalar is not an integer: {value!r}"
            )
        return value
    if kind == "BOOLEAN":
        if not isinstance(value, bool):
            raise _protocol_error(f"{type_name} scalar is not a bool: {value!r}")
        return value
    if kind in ("TEXT", "VARCHAR", "CHAR"):
        if not isinstance(value, str):
            raise _protocol_error(f"{type_name} scalar is not a string: {value!r}")
        return value
    if kind in ("FLOAT", "REAL"):
        return _narrow_to_f32(_require_finite_number(kind, value))
    if kind == "DOUBLE":
        return _require_finite_number(kind, value)
    raise _protocol_error(
        f"bare SQL value is not valid for {type_name}: {value!r}"
    )


def _require_finite_number(tag: str, inner: Any) -> float:
    if inner is None:
        # serde_json encodes NaN / +-Inf as null, which erases which of the
        # three it was. Failing loudly beats inventing a value (D17).
        raise _protocol_error(
            f"{tag} value arrived as JSON null: serde_json encodes non-finite "
            "floats (NaN, +Inf, -Inf) as null, so the original value cannot be "
            "recovered. Avoid non-finite results over the server client."
        )
    if isinstance(inner, bool) or not isinstance(inner, (int, float)):
        raise _protocol_error(f"{tag} payload is not a number: {inner!r}")
    return float(inner)


def _result_columns(body: Mapping[str, Any]) -> Tuple[List[str], Optional[List[Optional[str]]]]:
    columns = body.get("columns")
    if columns is None:
        return [], None
    if not isinstance(columns, list):
        raise _protocol_error(f"'columns' is not a list: {columns!r}")
    names: List[str] = []
    types: Optional[List[Optional[str]]] = [] if body.get("values") == "scalar" else None
    for column in columns:
        if not isinstance(column, dict) or not isinstance(column.get("name"), str):
            raise _protocol_error(f"invalid column descriptor: {column!r}")
        names.append(column["name"])
        if types is not None:
            data_type = column.get("data_type")
            types.append(data_type if isinstance(data_type, str) else None)
    return names, types


def _rows_to_dicts(
    names: Sequence[str],
    rows: Any,
    types: Optional[Sequence[Optional[str]]] = None,
) -> List[Dict[str, Any]]:
    if rows is None:
        return []
    if not isinstance(rows, list):
        raise _protocol_error(f"'rows' is not a list: {rows!r}")
    if not rows:
        return []
    out: List[Dict[str, Any]] = []
    kinds: Optional[List[Optional[str]]] = None
    fast_pair = False
    prepared = False
    for row in rows:
        if not isinstance(row, list):
            raise _protocol_error(f"row is not a list: {row!r}")
        if len(row) != len(names):
            raise _protocol_error(
                f"row has {len(row)} value(s) but the result declares "
                f"{len(names)} column(s): {row!r}"
            )
        if not prepared:
            if types is not None and len(types) != len(names):
                raise _protocol_error(
                    f"column types ({len(types)}) do not match column names "
                    f"({len(names)})"
                )
            if types is not None:
                kinds = [_scalar_kind(type_name) for type_name in types]
                fast_pair = (
                    kinds == ["INTEGER", "DOUBLE"]
                    and len(names) == 2
                    and names[0] != names[1]
                )
            prepared = True
        # Column order and last-wins duplicate handling match the embedded
        # PyDict::set_item loop in embedded/sql.rs::execution_result_to_py.
        if fast_pair:
            left = row[0]
            right = row[1]
            # Builtin int/float skip the per-cell kind walk. bool is its own
            # type, so it still falls through and raises. Subclasses, None,
            # and tagged objects keep the existing unwrapper. A JSON integer
            # in a DOUBLE column becomes a float.
            if type(left) is int and type(right) is float:
                record = {names[0]: left, names[1]: right}
            elif type(left) is int and type(right) is int:
                record = {names[0]: left, names[1]: float(right)}
            else:
                record = {
                    names[0]: _unwrap_scalar_kind(left, types[0] or "INTEGER", "INTEGER"),
                    names[1]: _unwrap_scalar_kind(right, types[1] or "DOUBLE", "DOUBLE"),
                }
        elif kinds is None:
            record = {}
            for name, value in zip(names, row):
                record[name] = _unwrap_sql_value(value)
        else:
            record = {}
            for name, value, type_name, kind in zip(names, row, types, kinds):
                if kind is None:
                    record[name] = _unwrap_sql_value(value)
                else:
                    record[name] = _unwrap_scalar_kind(value, type_name or kind, kind)
        out.append(record)
    return out


def _result_from_body(body: Mapping[str, Any]) -> SqlResult:
    names, types = _result_columns(body)
    if names:
        return _rows_to_dicts(names, body.get("rows"), types)
    affected = body.get("affected_rows")
    if affected is None:
        return None
    if not isinstance(affected, int) or isinstance(affected, bool):
        raise _protocol_error(f"'affected_rows' is not an integer: {affected!r}")
    return affected


def _parse_json(text: str, *, context: str) -> Any:
    try:
        return json.loads(text)
    except ValueError as exc:
        raise _protocol_error(
            f"{context} response body is not JSON: {exc} ({text[:200]!r})"
        ) from exc


def _raise_for_error(status: int, text: str) -> None:
    """Translate an error response into ``AlopexError`` with the server's code."""
    body: Any = None
    try:
        body = json.loads(text)
    except ValueError:
        body = None
    error = body.get("error") if isinstance(body, dict) else None
    if not isinstance(error, dict) or not isinstance(error.get("code"), str):
        raise _protocol_error(
            f"server returned HTTP {status} without the documented "
            f"{{'error': {{'code', 'message', 'correlation_id'}}}} body: {text[:200]!r}"
        )
    message = error.get("message")
    raise _alopex_error(
        error["code"],
        message if isinstance(message, str) and message else f"server returned HTTP {status}",
        correlation_id=error.get("correlation_id"),
        http_status=status,
    )


# ---------------------------------------------------------------------------
# Connection target
# ---------------------------------------------------------------------------


def _is_loopback(host: str) -> bool:
    if host in ("localhost", "localhost.localdomain"):
        return True
    candidate = host[1:-1] if host.startswith("[") and host.endswith("]") else host
    try:
        return ipaddress.ip_address(candidate).is_loopback
    except ValueError:
        return False


#: Target kinds returned by :func:`resolve_connect_target`.
TARGET_REMOTE = "remote"
TARGET_MEMORY = "memory"
TARGET_PATH = "path"

#: Keyword options that mean something to the embedded constructors. Every other
#: option belongs to the server client and is refused on an embedded target.
EMBEDDED_CONNECT_OPTIONS = ("thread_mode",)


def resolve_connect_target(
    target: str, options: Mapping[str, Any]
) -> Tuple[str, str]:
    """Classify a connection target for :func:`alopex.connect` (D3).

    Returns ``(kind, value)`` where *kind* is :data:`TARGET_REMOTE` (value is the
    URL), :data:`TARGET_MEMORY`, or :data:`TARGET_PATH` (value is a filesystem
    path). Target parsing lives here so the scheme rules and the stable codes
    they raise stay next to the client that defines them.

    Raises:
        NotImplementedError: ``s3://`` targets (``ALOPEX-PY204``).
        ValueError: An unusable target, or a server-only option on an embedded
            target (``ALOPEX-PY205``).
    """
    if not isinstance(target, str) or not target.strip():
        raise _invalid_target("connection target must be a non-empty string")
    target = target.strip()
    parts = urlsplit(target)
    # A single-letter scheme is a Windows drive letter, not a URL scheme.
    scheme = parts.scheme.lower() if len(parts.scheme) > 1 else ""

    if scheme in ("http", "https", "unix"):
        return (TARGET_REMOTE, target)

    for option in options:
        if option not in EMBEDDED_CONNECT_OPTIONS:
            raise _invalid_target(
                f"option {option!r} is only meaningful for a server target; "
                f"embedded targets accept {list(EMBEDDED_CONNECT_OPTIONS)}"
            )

    if scheme == "s3":
        raise _unsupported(
            f"connect({target!r})",
            "the Python bindings do not expose the embedded object-store URI "
            "opener yet; open the database locally or point at a server URL",
        )
    if scheme == "file":
        path = url2pathname(parts.path)
        if not path:
            raise _invalid_target(f"file:// target has no path: {target!r}")
        return (TARGET_PATH, path)
    if scheme:
        raise _invalid_target(
            f"unsupported connection scheme {scheme!r}: expected http, https, "
            "unix, file, a filesystem path, or ':memory:'"
        )
    if target == ":memory:":
        return (TARGET_MEMORY, target)
    return (TARGET_PATH, target)


class _Target:
    """A validated http(s) endpoint plus the API prefix carried in its path."""

    __slots__ = ("scheme", "host", "port", "prefix", "url", "unix_path")

    def __init__(self, url: str, *, insecure: bool, api_prefix: Optional[str]) -> None:
        if not isinstance(url, str) or not url.strip():
            raise _invalid_target("server URL must be a non-empty string")
        parts = urlsplit(url.strip())
        if parts.scheme == "unix":
            # `unix:///absolute/path` keeps the socket path in `path` and has no
            # host. The API prefix is not part of that path.
            socket_path = url2pathname(parts.path)
            if not socket_path.startswith("/"):
                raise _invalid_target(
                    f"unix URL needs an absolute socket path, got {url!r}"
                )
            self.scheme = "unix"
            self.host = "localhost"
            self.port = 80
            self.unix_path = socket_path
            prefix = "" if api_prefix is None else api_prefix
            prefix = prefix.rstrip("/")
            if prefix and not prefix.startswith("/"):
                prefix = "/" + prefix
            self.prefix = prefix
            self.url = f"unix://{socket_path}{prefix}"
            return
        self.unix_path = None
        if parts.scheme not in ("http", "https"):
            raise _invalid_target(
                f"server URL must use http://, https://, or unix://, got {url!r}"
            )
        if not parts.hostname:
            raise _invalid_target(f"server URL has no host: {url!r}")
        self.scheme = parts.scheme
        self.host = parts.hostname
        try:
            explicit_port = parts.port
        except ValueError as exc:
            raise _invalid_target(f"server URL has an invalid port: {url!r}") from exc
        # `parts.port or default` used to swallow an explicit `:0`, because 0 is
        # falsy: the client then silently connected to 80/443 instead of the
        # endpoint the URL named. A port templated from an unset config value is
        # exactly how that happens, so reject it like any other unusable target.
        if explicit_port == 0:
            raise _invalid_target(f"server URL has an invalid port: {url!r}")
        self.port = (
            explicit_port
            if explicit_port is not None
            else (443 if parts.scheme == "https" else 80)
        )
        if self.scheme == "http" and not insecure and not _is_loopback(self.host):
            # Same posture as the CLI's validate_base_url: https is required off
            # loopback unless the caller opts out explicitly (D16).
            raise _invalid_target(
                f"plaintext http:// to a non-loopback host is refused ({self.host}); "
                "use https:// or pass insecure=True to accept an unencrypted link"
            )
        prefix = api_prefix if api_prefix is not None else parts.path
        prefix = prefix.rstrip("/")
        if prefix and not prefix.startswith("/"):
            prefix = "/" + prefix
        self.prefix = prefix
        # Rebuild the authority from host and port instead of reusing netloc:
        # any userinfo in the URL is meaningless to this client (credentials go
        # through api_key/headers) and must not be echoed back in `url` or in
        # the error messages that quote it.
        host_part = f"[{self.host}]" if ":" in self.host else self.host
        default_port = 443 if self.scheme == "https" else 80
        authority = host_part if self.port == default_port else f"{host_part}:{self.port}"
        self.url = f"{self.scheme}://{authority}{self.prefix}"

    def path(self, suffix: str) -> str:
        return f"{self.prefix}{suffix}"


# ---------------------------------------------------------------------------
# Transport
# ---------------------------------------------------------------------------


class _HttpTransport:
    """One connection per instance, serialized by a lock (D15).

    Share nothing across threads: build one ``RemoteDatabase`` per thread when
    concurrency matters.
    """

    def __init__(
        self,
        target: _Target,
        *,
        timeout: float,
        headers: Mapping[str, str],
        ssl_context: Any,
        retries: int,
        keep_alive: bool,
        idle_reconnect_seconds: Optional[float],
    ) -> None:
        self._target = target
        self._timeout = timeout
        self._headers = dict(headers)
        self._ssl_context = ssl_context
        self._retries = retries
        self._keep_alive = keep_alive
        self._idle_reconnect_seconds = idle_reconnect_seconds
        self._lock = threading.RLock()
        self._conn: Optional[_http_client.HTTPConnection] = None
        self._sock: Optional[socket.socket] = None
        self._buf = bytearray()
        self._last_used = 0.0
        self._in_flight = False

    @property
    def in_flight(self) -> bool:
        """Whether an exchange is between its request and its response."""
        return self._in_flight

    # -- connection lifecycle ------------------------------------------------

    def _new_connection(self, timeout: float) -> _http_client.HTTPConnection:
        if self._target.scheme == "https":
            # Imported lazily: minimal Python builds may ship without _ssl, and
            # plain http (including the loopback e2e lane) must still work.
            import ssl as _ssl

            context = self._ssl_context or _ssl.create_default_context()
            return _http_client.HTTPSConnection(
                self._target.host,
                self._target.port,
                timeout=timeout,
                context=context,
            )
        return _http_client.HTTPConnection(
            self._target.host, self._target.port, timeout=timeout
        )

    def _drop(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None
        if self._sock is not None:
            try:
                self._sock.close()
            except Exception:
                pass
            self._sock = None
        self._buf.clear()

    def _acquire(self, timeout: float) -> _http_client.HTTPConnection:
        if self._conn is not None:
            idle = time.monotonic() - self._last_used
            stale = self._idle_reconnect_seconds is not None and (
                idle >= self._idle_reconnect_seconds
            )
            if stale:
                self._drop()
        if self._conn is None:
            self._conn = self._new_connection(timeout)
        else:
            self._conn.timeout = timeout
            if self._conn.sock is not None:
                self._conn.sock.settimeout(timeout)
        return self._conn

    def close(self) -> None:
        with self._lock:
            self._drop()

    # -- requests ------------------------------------------------------------

    def request(
        self,
        method: str,
        path: str,
        payload: Optional[Mapping[str, Any]] = None,
        *,
        timeout: Optional[float] = None,
        _trace_id: Optional[str] = None,
        _begin_session: bool = False,
    ) -> Tuple[int, str]:
        effective = self._timeout if timeout is None else float(timeout)
        body = None if payload is None else json.dumps(payload).encode("utf-8")
        headers = dict(self._headers)
        if _begin_session:
            headers["Alopex-Begin-Session"] = "1"
        if _trace_id is not None:
            # Override only this request, even if the configured key used other case.
            for key in list(headers):
                if key.lower() == "x-correlation-id":
                    del headers[key]
            headers["x-correlation-id"] = "diag-" + _trace_id
        if body is not None:
            headers["Content-Type"] = "application/json"
        headers.setdefault("Accept", "application/json")
        headers["Alopex-Sql-Values"] = "scalar"
        if not self._keep_alive:
            headers["Connection"] = "close"
        with self._lock:
            # `_lock` is reentrant, so it alone would not stop a finalizer that
            # fired on this thread mid-exchange from interleaving a second
            # request on the same connection. `in_flight` is what the cleanup
            # path in RemoteDatabase checks before it sends anything (D21).
            self._in_flight = True
            try:
                return self._send(method, path, body, headers, effective)
            finally:
                self._in_flight = False

    def _send(
        self,
        method: str,
        path: str,
        body: Optional[bytes],
        headers: Dict[str, str],
        timeout: float,
    ) -> Tuple[int, str]:
        if self._target.scheme == "https":
            return self._send_https(method, path, body, headers, timeout)
        return self._send_plain(method, path, body, headers, timeout)

    def _send_https(
        self,
        method: str,
        path: str,
        body: Optional[bytes],
        headers: Dict[str, str],
        timeout: float,
    ) -> Tuple[int, str]:
        attempts = max(1, self._retries + 1)
        last: Optional[BaseException] = None
        for _ in range(attempts):
            conn = self._acquire(timeout)
            # Connecting is a separate step on purpose: only a failure here is
            # retryable, because not one byte of the request has been written.
            if conn.sock is None:
                try:
                    conn.connect()
                except (socket.timeout, TimeoutError) as exc:
                    self._drop()
                    raise _alopex_error(
                        ERROR_TIMEOUT,
                        f"connecting to {self._target.url} timed out after {timeout}s",
                    ) from exc
                except (OSError, _http_client.HTTPException) as exc:
                    self._drop()
                    last = exc
                    continue
            try:
                conn.request(method, path, body=body, headers=headers)
                response = conn.getresponse()
                raw = response.read()
                should_close = response.will_close
            except (socket.timeout, TimeoutError) as exc:
                self._drop()
                raise _alopex_error(
                    ERROR_TIMEOUT,
                    f"{method} {path} timed out after {timeout}s "
                    f"(server {self._target.url})",
                ) from exc
            except (OSError, _http_client.HTTPException) as exc:
                # The request is already on the wire. Alopex writes are not
                # idempotent, so this never becomes a retry (D13).
                self._drop()
                raise _alopex_error(
                    ERROR_CONNECT_FAILED,
                    f"{method} {path} failed against {self._target.url} after the "
                    f"request was sent; it was not retried because Alopex writes "
                    f"are not idempotent: {exc}",
                ) from exc
            self._last_used = time.monotonic()
            if should_close or not self._keep_alive:
                self._drop()
            return response.status, raw.decode("utf-8", errors="replace")
        raise _alopex_error(
            ERROR_CONNECT_FAILED,
            f"could not connect to {self._target.url}: {last}",
        )

    def _acquire_plain(self, timeout: float) -> socket.socket:
        if self._sock is not None:
            idle = time.monotonic() - self._last_used
            stale = self._idle_reconnect_seconds is not None and (
                idle >= self._idle_reconnect_seconds
            )
            if stale:
                self._drop()
        if self._sock is None:
            if self._target.scheme == "unix":
                sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                sock.settimeout(timeout)
                try:
                    sock.connect(self._target.unix_path)
                except OSError:
                    sock.close()
                    raise
                self._sock = sock
            else:
                self._sock = socket.create_connection(
                    (self._target.host, self._target.port), timeout
                )
                self._sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            self._buf.clear()
        if self._sock.gettimeout() != timeout:
            self._sock.settimeout(timeout)
        return self._sock

    def _send_plain(
        self,
        method: str,
        path: str,
        body: Optional[bytes],
        headers: Dict[str, str],
        timeout: float,
    ) -> Tuple[int, str]:
        attempts = max(1, self._retries + 1)
        last: Optional[BaseException] = None
        for _ in range(attempts):
            try:
                sock = self._acquire_plain(timeout)
            except (socket.timeout, TimeoutError) as exc:
                self._drop()
                raise _alopex_error(
                    ERROR_TIMEOUT,
                    f"connecting to {self._target.url} timed out after {timeout}s",
                ) from exc
            except OSError as exc:
                self._drop()
                last = exc
                continue
            wrote = False
            try:
                # Mark the exchange as sent before the first byte. A failure
                # while writing must not retry, including a partial send (D13).
                wrote = True
                self._write_plain(sock, method, path, body, headers)
                status, raw, should_close = self._read_plain(sock)
            except (socket.timeout, TimeoutError) as exc:
                self._drop()
                raise _alopex_error(
                    ERROR_TIMEOUT,
                    f"{method} {path} timed out after {timeout}s "
                    f"(server {self._target.url})",
                ) from exc
            except OSError as exc:
                self._drop()
                if not wrote:
                    last = exc
                    continue
                raise _alopex_error(
                    ERROR_CONNECT_FAILED,
                    f"{method} {path} failed against {self._target.url} after the "
                    f"request was sent; it was not retried because Alopex writes "
                    f"are not idempotent: {exc}",
                ) from exc
            self._last_used = time.monotonic()
            if should_close or not self._keep_alive:
                self._drop()
            return status, raw.decode("utf-8", errors="replace")
        raise _alopex_error(
            ERROR_CONNECT_FAILED,
            f"could not connect to {self._target.url}: {last}",
        )

    def _write_plain(
        self,
        sock: socket.socket,
        method: str,
        path: str,
        body: Optional[bytes],
        headers: Dict[str, str],
    ) -> None:
        host = f"[{self._target.host}]" if ":" in self._target.host else self._target.host
        if self._target.port != 80:
            host = f"{host}:{self._target.port}"
        lines = [f"{method} {path} HTTP/1.1", f"Host: {host}"]
        for key, value in headers.items():
            lines.append(f"{key}: {value}")
        if body is not None:
            lines.append(f"Content-Length: {len(body)}")
        payload = ("\r\n".join(lines) + "\r\n\r\n").encode("latin-1")
        if body:
            payload += body
        sock.sendall(payload)

    def _read_plain(self, sock: socket.socket) -> Tuple[int, bytes, bool]:
        first = None
        if not self._buf:
            packet = sock.recv(4096)
            if not packet:
                raise OSError("connection closed before the HTTP headers")
            end = packet.find(b"\r\n\r\n")
            if end >= 0:
                header = packet[:end]
                first = packet
                body_start = end + 4
            else:
                self._buf.extend(packet)
        if first is None:
            header = self._read_until(sock, b"\r\n\r\n")
        lines = header.split(b"\r\n")
        if not lines or not lines[0]:
            raise OSError("empty HTTP status line")
        parts = lines[0].decode("latin-1").split(" ", 2)
        if len(parts) < 2:
            raise OSError(f"invalid HTTP status line: {lines[0]!r}")
        try:
            status = int(parts[1])
        except ValueError as exc:
            raise OSError(f"invalid HTTP status: {lines[0]!r}") from exc
        connection = b""
        transfer_encoding = b""
        content_length = None
        for line in lines[1:]:
            if not line:
                continue
            name, sep, value = line.partition(b":")
            if not sep:
                raise OSError(f"invalid HTTP header: {line!r}")
            field = name.strip().lower()
            if field == b"connection":
                connection = value.lower()
            elif field == b"transfer-encoding":
                transfer_encoding = value.lower()
            elif field == b"content-length":
                content_length = value.decode("latin-1").strip()
        should_close = b"close" in connection or parts[0] == "HTTP/1.0" and (
            b"keep-alive" not in connection
        )
        if b"chunked" in transfer_encoding:
            if first is not None:
                self._buf.extend(first[body_start:])
            raw = self._read_chunked(sock)
        elif content_length is not None:
            try:
                length = int(content_length)
            except ValueError as exc:
                raise OSError("invalid Content-Length") from exc
            if first is not None and len(first) - body_start == length:
                raw = first[body_start:]
            else:
                if first is not None:
                    self._buf.extend(first[body_start:])
                raw = self._read_exact(sock, length)
        else:
            if first is not None:
                self._buf.extend(first[body_start:])
            while True:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                self._buf.extend(chunk)
            raw = bytes(self._buf)
            self._buf.clear()
            should_close = True
        return status, raw, should_close

    def _read_until(self, sock: socket.socket, marker: bytes) -> bytes:
        while marker not in self._buf:
            chunk = sock.recv(4096)
            if not chunk:
                raise OSError("connection closed before the HTTP headers")
            self._buf.extend(chunk)
            if len(self._buf) > 1024 * 1024:
                raise OSError("HTTP headers exceed 1 MiB")
        index = self._buf.find(marker)
        header = bytes(self._buf[:index])
        del self._buf[: index + len(marker)]
        return header

    def _read_exact(self, sock: socket.socket, length: int) -> bytes:
        while len(self._buf) < length:
            chunk = sock.recv(max(4096, length - len(self._buf)))
            if not chunk:
                raise OSError("connection closed before the HTTP body")
            self._buf.extend(chunk)
        body = bytes(self._buf[:length])
        del self._buf[:length]
        return body

    def _read_line(self, sock: socket.socket) -> bytes:
        while b"\n" not in self._buf:
            chunk = sock.recv(4096)
            if not chunk:
                raise OSError("connection closed during a chunked body")
            self._buf.extend(chunk)
        index = self._buf.find(b"\n")
        line = bytes(self._buf[:index])
        del self._buf[: index + 1]
        return line[:-1] if line.endswith(b"\r") else line

    def _read_chunked(self, sock: socket.socket) -> bytes:
        chunks: List[bytes] = []
        while True:
            line = self._read_line(sock)
            size_text = line.split(b";", 1)[0].strip()
            try:
                size = int(size_text, 16)
            except ValueError as exc:
                raise OSError(f"invalid chunk size: {line!r}") from exc
            if size == 0:
                while self._read_line(sock):
                    pass
                break
            chunks.append(self._read_exact(sock, size))
            if self._read_exact(sock, 2) != b"\r\n":
                raise OSError("chunk is missing its trailing CRLF")
        return b"".join(chunks)


# ---------------------------------------------------------------------------
# Transaction
# ---------------------------------------------------------------------------


class RemoteTransaction:
    """A server session transaction.

    ``begin()`` mints ``session_id`` locally and does not call the server.
    The first statement sends ``Alopex-Begin-Session: 1`` with that id, and
    the server opens the transaction in the same request. Later statements,
    ``commit``, and ``rollback`` use ``/session/{id}/...`` only after that
    open has happened. ``commit`` or ``rollback`` before any statement stays
    local.

    The server always opens sessions read-write and has no read-only mode, so
    :meth:`RemoteDatabase.begin` refuses ``TxnMode.READ_ONLY`` rather than
    silently upgrading it (D10).  Sessions also expire after the server's
    ``session_ttl`` (300s by default); the resulting ``SESSION_EXPIRED`` code is
    forwarded unchanged.
    """

    def __init__(
        self, database: "RemoteDatabase", session_id: str, expires_at: Optional[str]
    ) -> None:
        self._database = database
        self._session_id = session_id
        self._expires_at = expires_at
        self._state = "active"
        # True once a statement request has been sent for this id. Rollback
        # before that would be a request for a session the server never opened.
        self._opened = False
        self._begin_sent = False

    @property
    def session_id(self) -> str:
        return self._session_id

    @property
    def expires_at(self) -> Optional[str]:
        """RFC 3339 expiry from the response that opened the session, if any."""
        return self._expires_at

    @property
    def status(self) -> Dict[str, str]:
        # Keys *and* values match the embedded PyTransaction.status (D22): an
        # active server session is the remote form of the embedded
        # Open/Committable session status, which reports "committable".
        return {
            "state": self._state,
            "stream_effect": "committable" if self._state == "active" else "closed",
        }

    def execute_sql(
        self,
        sql: str,
        params: Optional[Sequence[Any]] = None,
        *,
        timeout: Optional[float] = None,
    ) -> SqlResult:
        self._ensure_active()
        opening = not self._opened

        def mark_sent() -> None:
            if opening:
                self._begin_sent = True

        try:
            result = self._database._execute_sql(
                sql,
                params,
                session_id=self._session_id,
                timeout=timeout,
                begin_session=opening,
                on_send=mark_sent,
            )
        except Exception:
            if opening and self._begin_sent:
                # The server may have opened the session before the error
                # reached us. Drop it so a retry can create the same id again.
                self._begin_sent = False
                self._database._end_session_quietly(self._session_id)
            raise
        if self._begin_sent:
            self._opened = True
            echoed = self._database._last_expires_at
            if isinstance(echoed, str):
                self._expires_at = echoed
        return result

    def commit(self) -> None:
        self._ensure_active()
        if self._opened:
            self._database._session_action(self._session_id, "commit")
        self._state = "committed"

    def rollback(self) -> None:
        self._ensure_active()
        if self._opened:
            self._database._session_action(self._session_id, "rollback")
        self._state = "rolled_back"

    def __enter__(self) -> "RemoteTransaction":
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> bool:
        if self._state == "active":
            self.rollback()
        return False

    def __del__(self) -> None:
        # Mirror PyTransaction::drop (crates/alopex-py/src/embedded/transaction.rs):
        # an abandoned handle must not leave a committable write transaction on
        # the server for a whole session_ttl sweep (D21).
        try:
            self._rollback_quietly()
        except Exception:  # pragma: no cover - finalizers must never raise
            pass

    def _rollback_quietly(self) -> None:
        """Best-effort rollback for finalization and :meth:`RemoteDatabase.close`.

        Never raises: the session may already be unreachable (closed handle,
        dead server, expired lease), and a cleanup path that raised would be
        worse than the leak it repairs. The state moves to ``rolled_back``
        either way, exactly like the embedded drop, so the handle cannot be
        used again.
        """
        if self._state != "active":
            return
        self._state = "rolled_back"
        if self._opened or self._begin_sent:
            self._database._end_session_quietly(self._session_id)

    def _ensure_active(self) -> None:
        if self._state != "active":
            raise _alopex_error(
                ERROR_CLOSED, f"transaction is already {self._state}"
            )

    # -- explicit refusals ---------------------------------------------------

    def prepare(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported(
            "Transaction.prepare",
            "the server session API does not expose prepared statement handles",
        )

    def execute_many(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported(
            "Transaction.execute_many",
            "the server session API has no atomic parameter batch endpoint",
        )

    def savepoint(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Transaction.savepoint", _SAVEPOINT_REASON)

    def rollback_to(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Transaction.rollback_to", _SAVEPOINT_REASON)

    def release(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Transaction.release", _SAVEPOINT_REASON)

    def execute_sql_stream(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Transaction.execute_sql_stream", _STREAM_REASON)

    def query_stream(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Transaction.query_stream", _STREAM_REASON)

    def get(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Transaction.get", _KV_REASON)

    def put(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Transaction.put", _KV_REASON)

    def delete(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Transaction.delete", _KV_REASON)

    def scan_prefix(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Transaction.scan_prefix", _KV_REASON)

    def scan_range(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Transaction.scan_range", _KV_REASON)

    def scan_prefix_page(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Transaction.scan_prefix_page", _KV_REASON)

    def scan_range_page(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Transaction.scan_range_page", _KV_REASON)

    def search_keys(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Transaction.search_keys", _KV_REASON)

    def upsert_vector(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Transaction.upsert_vector", _KV_REASON)

    def search_similar(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Transaction.search_similar", _KV_REASON)



    def get_vector(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Transaction.get_vector", _KV_REASON)

    def get_vectors(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Transaction.get_vectors", _KV_REASON)

    def upsert_to_hnsw(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Transaction.upsert_to_hnsw", _HNSW_REASON)

    def upsert_to_hnsw_batch(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Transaction.upsert_to_hnsw_batch", _HNSW_REASON)

    def delete_from_hnsw(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Transaction.delete_from_hnsw", _HNSW_REASON)


# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------


class RemoteDatabase:
    """``alopex.Database``'s calling convention, executed on a server.

    Args:
        url: ``http(s)://host:port`` with an optional API prefix in the path.
        api_key: Sent as ``x-api-key`` when the server runs ``auth_mode = dev``.
        timeout: Default per-request deadline in seconds (D14).
        sql_path: Overrides the SQL endpoint (defaults to ``<prefix>/sql``;
            ``/api/sql/query`` is the same handler).
        api_prefix: Overrides the prefix taken from the URL path.
        headers: Extra headers, e.g. ``{"Authorization": "Bearer ..."}``.
        ssl_context: Replaces ``ssl.create_default_context()`` for https (mTLS).
        insecure: Allows plaintext http to a non-loopback host.
        retries: Retries for connection establishment only; never resends a
            request that was already written (D13).
        keep_alive: Reuse one connection across calls.
        idle_reconnect_seconds: Reconnect before sending when the connection has
            been idle at least this long. ``None`` disables the check.
        sql_timing_sink: Optional private callback for SQL timing diagnostics.
            It receives numeric counters plus a UUID trace ID and a fixed schema
            name, never SQL, rows, URL or paths. It runs only after a nonempty
            SQL request succeeds and its response is parsed into a result; blank
            SQL, HTTP errors, and parse failures do not invoke it. Callback
            failures do not affect the SQL result.

    The constructor opens no socket, so building a client never blocks and never
    touches the network.
    """

    def __init__(
        self,
        url: str,
        *,
        api_key: Optional[str] = None,
        timeout: float = DEFAULT_TIMEOUT,
        sql_path: Optional[str] = None,
        api_prefix: Optional[str] = None,
        headers: Optional[Mapping[str, str]] = None,
        ssl_context: Any = None,
        insecure: bool = False,
        retries: int = 0,
        keep_alive: bool = True,
        idle_reconnect_seconds: Optional[float] = DEFAULT_IDLE_RECONNECT_SECONDS,
        sql_timing_sink: Optional[Any] = None,
    ) -> None:
        # `isinstance(True, int)` is True, so a flag passed by mistake used to be
        # accepted as a 1-second deadline. `retries` already excludes bool below.
        if (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not 0 < float(timeout) < float("inf")
        ):
            raise _invalid_target("timeout must be a finite positive number of seconds")
        if not isinstance(retries, int) or isinstance(retries, bool) or retries < 0:
            raise _invalid_target("retries must be a non-negative integer")
        self._target = _Target(url, insecure=insecure, api_prefix=api_prefix)
        request_headers: Dict[str, str] = dict(headers or {})
        if api_key is not None:
            request_headers.setdefault("x-api-key", api_key)
        self._sql_path = sql_path if sql_path is not None else self._target.path("/sql")
        self._transport = _HttpTransport(
            self._target,
            timeout=float(timeout),
            headers=request_headers,
            ssl_context=ssl_context,
            retries=retries,
            keep_alive=keep_alive,
            idle_reconnect_seconds=idle_reconnect_seconds,
        )
        self._closed = False
        self._sql_timing_sink = sql_timing_sink
        self._last_routing_diagnostics: List[Any] = []
        # Weak, so an abandoned transaction is still collectable and its own
        # finalizer still runs; close() only needs the ones still alive (D21).
        self._transactions: "weakref.WeakSet[RemoteTransaction]" = weakref.WeakSet()
        # Sessions whose rollback could not be sent yet (see _end_session_quietly).
        self._pending_rollbacks: List[str] = []
        self._last_expires_at: Optional[str] = None

    # -- construction --------------------------------------------------------

    @classmethod
    def connect(cls, url: str, **options: Any) -> "RemoteDatabase":
        """Build a client for ``url``. Alias of the constructor."""
        return cls(url, **options)

    @property
    def url(self) -> str:
        """Normalized base URL, API prefix included."""
        return self._target.url

    @property
    def sql_path(self) -> str:
        return self._sql_path

    @property
    def last_routing_diagnostics(self) -> List[Any]:
        """``routing_diagnostics`` from the most recent ``/sql`` response.

        Remote-only: the embedded ``routing_diagnostics()`` reports engine-local
        state and has no server equivalent.
        """
        return list(self._last_routing_diagnostics)

    # -- core API ------------------------------------------------------------

    def execute_sql(
        self,
        sql: str,
        params: Optional[Sequence[Any]] = None,
        *,
        timeout: Optional[float] = None,
    ) -> SqlResult:
        """Execute one or more statements and return the last result.

        Returns the same shapes as ``Database.execute_sql``:
        ``list[dict[str, Any]]`` for SELECT, ``int`` for DML, ``None`` for DDL.
        """
        return self._execute_sql(sql, params, session_id=None, timeout=timeout)

    def begin(self, mode: Optional[Any] = None) -> RemoteTransaction:
        """Start a server session transaction without a network round trip.

        The id is local until the first statement. That statement creates the
        server session. ``TxnMode.READ_ONLY`` is refused: the server opens
        every session read-write and quietly upgrading the mode would be a
        correctness accident (D10).
        """
        self._ensure_open()
        if _is_read_only(mode):
            raise _unsupported(
                "Database.begin(TxnMode.READ_ONLY)",
                "server sessions are always read-write and refusing is safer "
                "than silently upgrading a read-only transaction",
            )
        txn = RemoteTransaction(self, str(uuid.uuid4()), None)
        self._transactions.add(txn)
        return txn

    def cluster_status(self) -> Dict[str, Any]:
        """Return the server's ``ClusterStatusSnapshot``.

        Same JSON schema as the embedded ``Database.cluster_status()`` and the
        gRPC ``cluster_json`` field.
        """
        self._ensure_open()
        body = self._request_json(
            "GET",
            self._target.path("/api/admin/status"),
            None,
            context="admin status",
        )
        cluster = body.get("cluster") if isinstance(body, dict) else None
        if not isinstance(cluster, dict):
            raise _protocol_error(
                f"admin status has no 'cluster' object: {str(body)[:200]!r}"
            )
        return cluster

    def close(self) -> None:
        """Release the connection. Idempotent, like the embedded ``close()``.

        Every session opened through :meth:`begin` that is still active is
        rolled back first (D21). Dropping the handle without this leaves a
        committable write transaction on the server until the ``session_ttl``
        sweep reaches it — up to twice the TTL — and anyone who knows the
        session id can still commit it.
        """
        if not self._closed:
            # Roll back before flipping _closed: _session_action goes through
            # _ensure_open.
            for txn in list(self._transactions):
                txn._rollback_quietly()
            self._drain_pending_rollbacks()
        self._transactions.clear()
        del self._pending_rollbacks[:]
        self._closed = True
        self._transport.close()

    def __enter__(self) -> "RemoteDatabase":
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> bool:
        self.close()
        return False

    # -- internals -----------------------------------------------------------

    def _ensure_open(self) -> None:
        if self._closed:
            raise _closed_error()

    def _execute_sql(
        self,
        sql: str,
        params: Optional[Sequence[Any]],
        *,
        session_id: Optional[str],
        timeout: Optional[float],
        begin_session: bool = False,
        on_send: Optional[Any] = None,
    ) -> SqlResult:
        self._ensure_open()
        sink = self._sql_timing_sink
        timing = {} if sink is not None else None
        started = time.perf_counter_ns() if timing is not None else 0
        # The embedded binder is the single source of truth for `?` (D2).
        bound = _bind_sql_params(sql, params)
        if not bound.strip():
            # Blank SQL preserves the existing no-request/no-result behavior.
            return None
        if timing is not None:
            timing["bind_ns"] = time.perf_counter_ns() - started
            trace_id = str(uuid.uuid4())
            timing["trace_id"] = trace_id
        else:
            trace_id = None
        request = {"sql": bound, "session_id": session_id, "streaming": False}
        if on_send is not None:
            on_send()
        body = self._request_json(
            "POST",
            self._sql_path,
            request,
            context="sql",
            timeout=timeout,
            _timing=timing,
            _trace_id=trace_id,
            _begin_session=begin_session,
        )
        if not isinstance(body, dict):
            raise _protocol_error(f"sql response is not an object: {str(body)[:200]!r}")
        echoed = body.get("session_id")
        if begin_session and echoed is not None and echoed != session_id:
            raise _protocol_error(
                f"sql response session_id {echoed!r} does not match {session_id!r}"
            )
        expires_at = body.get("expires_at")
        self._last_expires_at = expires_at if isinstance(expires_at, str) else None
        diagnostics = body.get("routing_diagnostics")
        self._last_routing_diagnostics = (
            list(diagnostics) if isinstance(diagnostics, list) else []
        )
        row_started = time.perf_counter_ns() if timing is not None else 0
        result = _result_from_body(body)
        if timing is not None:
            timing["rows_ns"] = time.perf_counter_ns() - row_started
            timing["total_ns"] = time.perf_counter_ns() - started
            timing["residual_ns"] = timing["total_ns"] - sum(
                timing[key] for key in ("bind_ns", "transport_ns", "parse_ns", "rows_ns")
            )
            timing["schema"] = "alopex.sql-client-timing/v1"
            timing["result_rows"] = len(result) if isinstance(result, list) else 0
            try:
                sink(timing)
            except Exception:
                # An optional observer must not turn a successful SQL call into
                # a failure, including when a non-callable was supplied.
                pass
        return result

    def _session_action(self, session_id: str, action: str) -> None:
        self._ensure_open()
        self._request_json(
            "POST",
            self._target.path(f"/session/{session_id}/{action}"),
            None,
            context=f"session {action}",
        )

    def _end_session_quietly(self, session_id: str) -> None:
        """Roll back ``session_id`` on a cleanup path, never raising (D21).

        A finalizer can fire on any thread and at any allocation, including one
        inside an exchange this client is already running. The transport lock is
        reentrant, so sending now would interleave two requests on one
        connection; park the session instead and drain it in :meth:`close`.
        """
        if self._closed:
            return
        if self._transport.in_flight:
            self._pending_rollbacks.append(session_id)
            return
        self._drain_pending_rollbacks()
        self._try_rollback(session_id)

    def _drain_pending_rollbacks(self) -> None:
        while self._pending_rollbacks:
            self._try_rollback(self._pending_rollbacks.pop(0))

    def _try_rollback(self, session_id: str) -> None:
        try:
            self._session_action(session_id, "rollback")
        except Exception:
            # Unreachable session: a dead server, an expired lease, or a closed
            # handle. The server's session_ttl sweep is the only remedy left and
            # a cleanup path that raised would be worse than the leak.
            pass

    def _request_json(
        self,
        method: str,
        path: str,
        payload: Optional[Mapping[str, Any]],
        *,
        context: str,
        timeout: Optional[float] = None,
        _timing: Optional[Dict[str, Any]] = None,
        _trace_id: Optional[str] = None,
        _begin_session: bool = False,
    ) -> Any:
        transport_started = time.perf_counter_ns() if _timing is not None else 0
        status, text = self._transport.request(
            method,
            path,
            payload,
            timeout=timeout,
            _trace_id=_trace_id,
            _begin_session=_begin_session,
        )
        if _timing is not None:
            _timing["transport_ns"] = time.perf_counter_ns() - transport_started
            _timing["response_chars"] = len(text)
        if status != 200:
            _raise_for_error(status, text)
        parse_started = time.perf_counter_ns() if _timing is not None else 0
        parsed = _parse_json(text, context=context)
        if _timing is not None:
            _timing["parse_ns"] = time.perf_counter_ns() - parse_started
        return parsed

    # -- explicit refusals (D7 / D8 / D9) ------------------------------------

    @property
    def thread_mode(self) -> Any:
        raise _unsupported("Database.thread_mode", _LOCAL_ONLY_REASON)

    def execute_sql_stream(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Database.execute_sql_stream", _STREAM_REASON)

    def query_stream(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Database.query_stream", _STREAM_REASON)

    def execute_shared(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported(
            "Database.execute_shared",
            "the server exposes its transaction lifecycle through session endpoints, "
            "not the embedded shared-execution request object",
        )

    def prepare(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported(
            "Database.prepare",
            "prepared-statement handles are local to an embedded database handle",
        )

    def copy_from_csv(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported(
            "Database.copy_from_csv",
            "the server has no request body stream equivalent to the embedded "
            "CSV reader",
        )

    def copy_to_csv(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported(
            "Database.copy_to_csv",
            "the server has no response body stream equivalent to the embedded "
            "CSV writer",
        )

    def list_sequences(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported(
            "Database.list_sequences",
            "the server does not expose the embedded sequence catalog accessor",
        )

    def flush(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported(
            "Database.flush",
            "durability is the server's own concern and it exposes no client-triggered flush",
        )

    def wal_overflow_stats(self) -> dict[str, int] | None:
        raise _unsupported(
            "Database.wal_overflow_stats",
            "the server does not expose the embedded WAL overflow accounting",
        )

    def memory_usage(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported(
            "Database.memory_usage",
            "the server reports process memory through /api/admin/metrics, which "
            "is not the embedded MemoryStats value",
        )

    def routing_diagnostics(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported(
            "Database.routing_diagnostics",
            "the embedded accessor reports local engine state; read "
            "RemoteDatabase.last_routing_diagnostics for what the server "
            "attached to the most recent /sql response",
        )

    def create_hnsw_index(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Database.create_hnsw_index", _HNSW_REASON)

    def search_hnsw(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Database.search_hnsw", _HNSW_REASON)

    def drop_hnsw_index(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Database.drop_hnsw_index", _HNSW_REASON)

    def get_hnsw_stats(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Database.get_hnsw_stats", _HNSW_REASON)

    def set_hnsw_cache_limit(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Database.set_hnsw_cache_limit", _HNSW_REASON)

    def hnsw_cache_stats(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Database.hnsw_cache_stats", _HNSW_REASON)

    def warm_hnsw_index(self, *_args: Any, **_kwargs: Any) -> Any:
        raise _unsupported("Database.warm_hnsw_index", _HNSW_REASON)

    @classmethod
    def open(cls, *_args: Any, **_kwargs: Any) -> "RemoteDatabase":
        raise _unsupported("Database.open", _CONSTRUCTOR_REASON)

    @classmethod
    def new(cls, *_args: Any, **_kwargs: Any) -> "RemoteDatabase":
        raise _unsupported("Database.new", _CONSTRUCTOR_REASON)

    @classmethod
    def open_in_memory(cls, *_args: Any, **_kwargs: Any) -> "RemoteDatabase":
        raise _unsupported("Database.open_in_memory", _CONSTRUCTOR_REASON)

    @classmethod
    def open_with_config(cls, *_args: Any, **_kwargs: Any) -> "RemoteDatabase":
        raise _unsupported("Database.open_with_config", _CONSTRUCTOR_REASON)


def _is_read_only(mode: Any) -> bool:
    if mode is None:
        return False
    try:
        return bool(mode == TxnMode.READ_ONLY)
    except TypeError:
        # TxnMode.__richcmp__ only accepts TxnMode; anything else is not a mode.
        raise TypeError(
            f"mode must be a TxnMode, got {type(mode).__name__}"
        ) from None


__all__ = [
    "RemoteDatabase",
    "RemoteTransaction",
    "resolve_connect_target",
    "EMBEDDED_CONNECT_OPTIONS",
    "TARGET_REMOTE",
    "TARGET_MEMORY",
    "TARGET_PATH",
    "CLIENT_ERROR_CODES",
    "DEFAULT_TIMEOUT",
    "ERROR_CONNECT_FAILED",
    "ERROR_TIMEOUT",
    "ERROR_PROTOCOL",
    "ERROR_UNSUPPORTED",
    "ERROR_INVALID_TARGET",
]
