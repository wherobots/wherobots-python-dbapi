"""Wherobots DB driver.

A PEP-0249 compatible driver for interfacing with Wherobots DB.
"""

import ssl
from importlib import metadata
from importlib.metadata import PackageNotFoundError
import logging
from packaging.version import Version
import platform
import requests
import tenacity
import threading
from typing import Any, Callable, Final, Union, Dict
import urllib.parse
import websockets.exceptions
import websockets.sync.client
from websockets.typing import Subprotocol
import certifi

from .connection import Connection
from .constants import (
    DEFAULT_CLOSE_TIMEOUT_SECONDS,
    DEFAULT_ENDPOINT,
    DEFAULT_READ_TIMEOUT_SECONDS,
    DEFAULT_RECONNECT_TIMEOUT_SECONDS,
    DEFAULT_SESSION_TYPE,
    DEFAULT_SESSION_WAIT_TIMEOUT_SECONDS,
    DEFAULT_STALE_QUERY_PROBE_SECONDS,
    MAX_MESSAGE_SIZE,
    OWNERSHIP_SUBPROTOCOL,
    PARAM_STYLE,
    PROTOCOL_VERSION,
    SESSION_FALLBACK_HEADER,
)
from .errors import (
    InterfaceError,
    OperationalError,
)
from .region import Region
from .runtime import Runtime
from .session_type import SessionType
from .types import (
    AppStatus,
    DataCompression,
    GeometryRepresentation,
    ResultsFormat,
)

apilevel = "2.0"
threadsafety = 1
paramstyle: Final[str] = PARAM_STYLE

# HTTP status codes that indicate transient server-side issues and should be retried.
# This follows the industry-standard set used by urllib3.util.Retry's status_forcelist.
TRANSIENT_HTTP_STATUS_CODES = {429, 502, 503, 504}

# Default timeout for individual HTTP requests (connect + read), in seconds.
DEFAULT_HTTP_TIMEOUT = 30


class _OwnershipTransportLogger(logging.LoggerAdapter):
    def isEnabledFor(self, level: int) -> bool:
        # WebSocket frame tracing includes credentials in the message body.
        return level >= logging.INFO and super().isEnabledFor(level)


def _resolve_dbapi_version() -> str:
    """Resolve this package's version, or "unknown" if it can't be found."""
    try:
        return metadata.version("wherobots-python-dbapi")
    except PackageNotFoundError:
        return "unknown"


# Resolved once at import: `importlib.metadata.version` scans the installed
# package database on each call, and the version can't change within a process.
_DBAPI_VERSION: Final[str] = _resolve_dbapi_version()


def gen_user_agent_header():
    python_version = platform.python_version()
    system = platform.system().lower()
    return {
        "User-Agent": f"wherobots-python-dbapi/{_DBAPI_VERSION} os/{system} python/{python_version}"
    }


# Canonical name of the shared, cross-service client-chain header.
WHEROBOTS_CLIENT_HEADER: Final[str] = "X-Wherobots-Client"


def _append_wherobots_client_hop(headers: Dict[str, str]) -> None:
    """Append this driver's hop to the shared ``X-Wherobots-Client`` header.

    ``X-Wherobots-Client`` is an ordered, append-only, comma-separated list of
    hops; the leftmost is the origin and each component appends its own hop on
    the right. DBAPI's hop is ``client=dbapi;ver=<version>``.

    The lookup is case-insensitive because HTTP header names are, and any
    differently-cased inbound key is collapsed into the canonical
    ``X-Wherobots-Client`` key so the request carries exactly one such header.

    This header is advisory: it is informational only and must never affect
    authentication. ``headers`` is mutated in place.
    """
    dbapi_hop = f"client=dbapi;ver={_DBAPI_VERSION}"

    # Find any existing hop chain case-insensitively and remove differently
    # cased duplicates so we don't emit two headers.
    existing_chain: Union[str, None] = None
    for key in [k for k in headers if k.lower() == WHEROBOTS_CLIENT_HEADER.lower()]:
        existing_chain = headers.pop(key)

    if existing_chain:
        headers[WHEROBOTS_CLIENT_HEADER] = f"{existing_chain}, {dbapi_hop}"
    else:
        headers[WHEROBOTS_CLIENT_HEADER] = dbapi_hop


def connect(
    host: str = DEFAULT_ENDPOINT,
    token: Union[str, None] = None,
    api_key: Union[str, None] = None,
    runtime: Union[str, Runtime, None] = None,
    region: Union[str, Region, None] = None,
    version: Union[str, None] = None,
    wait_timeout: float = DEFAULT_SESSION_WAIT_TIMEOUT_SECONDS,
    read_timeout: float = DEFAULT_READ_TIMEOUT_SECONDS,
    session_type: Union[SessionType, None] = None,
    force_new: bool = False,
    shutdown_after_inactive_seconds: Union[int, None] = None,
    results_format: Union[ResultsFormat, None] = None,
    data_compression: Union[DataCompression, None] = None,
    geometry_representation: Union[GeometryRepresentation, None] = None,
    cancel_event: Union[threading.Event, None] = None,
    extra_headers: Union[Dict[str, str], None] = None,
    stale_query_probe_seconds: Union[float, None] = DEFAULT_STALE_QUERY_PROBE_SECONDS,
    session_key: Union[str, None] = None,
    reconnect_timeout_seconds: Union[float, None] = DEFAULT_RECONNECT_TIMEOUT_SECONDS,
    session_key_exclusive: bool = False,
    require_execution_ownership: bool = False,
    environment_preset_id: Union[str, None] = None,
    environment_override_preset_id: Union[str, None] = None,
) -> Connection:
    """Create a connection to a Wherobots SQL session.

    :param runtime: The compute runtime to use. Accepts a ``Runtime`` enum value
        or a raw string; strings are passed to the API as-is. Override the
        default runtime set for your organization — only set this if you need a
        specific runtime instead of the one your administrator has configured.
        When omitted, your organization's default runtime is used.
    :param region: The compute region to run in. Accepts a ``Region`` enum value
        or a raw string (e.g. a BYOC region such as ``byoc-acme-us-east-1``);
        strings are passed to the API as-is. Override the default region set for
        your organization — only set this if you intend to use a specific region
        instead of the one your administrator has configured. When omitted, your
        organization's default region is used.
    :param extra_headers: Optional extra HTTP headers to send on the session
        requests and the WebSocket upgrade. Merged after the driver's own
        headers, so callers can pass through tracing/correlation headers. If it
        includes an ``X-Wherobots-Client`` hop chain, this driver appends its
        own ``client=dbapi;ver=<version>`` hop to the right of it. This header
        is advisory only and never affects authentication; ``extra_headers``
        cannot be used to override the ``Authorization``/``X-API-Key`` headers.
    :param stale_query_probe_seconds: How long a running query may go without
        any event from the SQL session before the driver re-asks the session
        for its state, in case its completion event was lost. Later probes
        back off to at most 8 times this interval. ``None`` disables probing;
        an invalid value (non-numeric, non-finite, or not positive) also
        disables it.
    :param session_key: Keeps this connection on SQL sessions of its own: the
        API reuses a session only for connections that ask with the same key,
        and never one opened without a key. When a session of the key's own
        would exceed a quota, the API shares one under another key instead;
        the connection's ``session_fallback`` then says so.
    :param reconnect_timeout_seconds: How long the connection keeps trying to
        reconnect to the same SQL session after losing its WebSocket, then
        re-attaches its pending queries, whose results still arrive. Only if
        it can't reconnect in time do they fail, with ``ConnectionLostError``.
        ``None`` disables reconnecting, as does an invalid value (non-numeric,
        non-finite, or not positive): pending queries then fail at once.
    :param session_key_exclusive: Keeps this connection's session to its
        ``session_key`` even over a quota: the API never shares it with
        another key, so the connection can stop it without cutting off
        another client. Requires ``session_key``. The connection's
        ``session_key_exclusive`` says whether the API did.
    :param require_execution_ownership: See :func:`connect_direct`.
    :param environment_preset_id: The environment preset to start the SQL
        session with. When omitted, your organization's default preset is used.
    :param environment_override_preset_id: The override preset to layer on the
        environment preset. When omitted, your organization's default override
        is used.
    """
    if not token and not api_key:
        raise ValueError("At least one of `token` or `api_key` is required")
    if token and api_key:
        raise ValueError("`token` and `api_key` can't be both provided")
    if session_key_exclusive and session_key is None:
        raise ValueError("`session_key_exclusive` requires a `session_key`")

    headers = gen_user_agent_header()
    # Merge caller-supplied headers first so the driver's own auth headers,
    # applied below, always win and can never be overridden.
    if extra_headers:
        headers.update(extra_headers)
    if token:
        headers["Authorization"] = f"Bearer {token}"
    elif api_key:
        headers["X-API-Key"] = api_key

    # Append this driver's hop to the shared client-chain header. Done after the
    # auth headers are set so it operates on the final, merged header set.
    _append_wherobots_client_hop(headers)

    host = host or DEFAULT_ENDPOINT
    session_type = session_type or DEFAULT_SESSION_TYPE

    # Normalize enum values to their string form and pass raw strings through
    # untouched. When omitted (None) the field is dropped from the request so
    # the API applies the organization's configured default.
    runtime_id = runtime.value if isinstance(runtime, Runtime) else runtime
    region_name = region.value if isinstance(region, Region) else region

    logging.info(
        "Requesting %s%s runtime %sin %s from %s ...",
        "new " if force_new else "",
        runtime_id or "org-default",
        f"running {version} " if version else "",
        region_name or "org-default",
        host,
    )

    # Default to HTTPS if the hostname doesn't explicitly specify a scheme.
    if not host.startswith("http:"):
        host = f"https://{host}"

    _check_cancelled(cancel_event)

    body: Dict[str, Any] = {
        "runtimeId": runtime_id,
        "shutdownAfterInactiveSeconds": shutdown_after_inactive_seconds,
        "version": version,
        "sessionType": session_type.value,
    }
    if session_key is not None:
        body["sessionKey"] = session_key
    if session_key_exclusive:
        body["sessionKeyExclusive"] = True
    # An empty ID means the default, and must not split session reuse from it.
    if environment_preset_id:
        body["environmentPresetId"] = environment_preset_id
    if environment_override_preset_id:
        body["environmentOverridePresetId"] = environment_override_preset_id

    try:
        resp = requests.post(
            url=f"{host}/sql/session",
            # `requests` omits query params whose value is None, so an omitted
            # region is simply not sent and the API applies the org default.
            params={"region": region_name, "force_new": force_new},
            json=body,
            headers=headers,
            timeout=DEFAULT_HTTP_TIMEOUT,
        )
        resp.raise_for_status()
    except requests.HTTPError as e:
        details = str(e)
        try:
            info = e.response.json()
            errors = info.get("errors", [])
            if errors and isinstance(errors, list):
                error = errors[0]
                details = f"{error['message']}: {error['details']}"
                # The way out of the error, e.g. how to raise a quota.
                if suggestion := error.get("suggestion"):
                    details = f"{details.rstrip('.')}. {suggestion}"
        except requests.JSONDecodeError:
            pass
        raise InterfaceError(f"Failed to create SQL session: {details}") from e

    # At this point we've been redirected to /sql/session/{session_id}, which we'll need to keep polling until the
    # session is in READY state.
    session_id_url = resp.url
    # The fallback header is on the API's 303, which `requests` followed. Other
    # redirects (a 307 or 308 to a canonical endpoint) may come before it, so
    # every hop is read, latest first.
    session_fallback = next(
        (
            hop.headers[SESSION_FALLBACK_HEADER]
            for hop in reversed([*resp.history, resp])
            if hop.headers.get(SESSION_FALLBACK_HEADER)
        ),
        None,
    )
    if session_fallback is not None:
        logging.warning(
            "The API gave this connection a shared SQL session (%s).", session_fallback
        )

    @tenacity.retry(
        stop=tenacity.stop_after_delay(wait_timeout),
        wait=tenacity.wait_exponential(multiplier=1, min=1, max=5),
        retry=(
            tenacity.retry_if_exception(
                lambda e: (
                    isinstance(e, requests.HTTPError)
                    and e.response.status_code in TRANSIENT_HTTP_STATUS_CODES
                )
            )
            | tenacity.retry_if_exception_type(tenacity.TryAgain)
        ),
        before_sleep=lambda _: _check_cancelled(cancel_event),
        reraise=True,
    )
    def get_ready_session() -> Dict[str, Any]:
        _check_cancelled(cancel_event)
        r = requests.get(session_id_url, headers=headers, timeout=DEFAULT_HTTP_TIMEOUT)
        r.raise_for_status()
        payload = r.json()
        status = AppStatus(payload.get("status"))
        logging.info(" ... %s", status)
        if status.is_starting():
            raise tenacity.TryAgain("SQL Session is not ready yet")
        elif status == AppStatus.READY:
            return payload
        else:
            logging.error("SQL session creation failed: %s; should not retry.", status)
            raise OperationalError(f"Failed to create SQL session: {status}")

    try:
        logging.info("Getting SQL session status from %s ...", session_id_url)
        session = get_ready_session()
        session_uri = session["appMeta"]["url"]
        logging.debug("SQL session URI from app status: %s", session_uri)
    except InterfaceError:
        raise
    except Exception as e:
        raise InterfaceError("Could not acquire SQL session!", e)

    session_id = (
        urllib.parse.urlparse(session_id_url).path.rstrip("/").rsplit("/", 1)[-1]
    )
    # The key the API created the session under, which differs from the one
    # asked for after a fallback, or when the organization ignores keys.
    api_payload = session.get("apiPayload")
    session_key_on_api = (
        api_payload.get("sessionKey") if isinstance(api_payload, dict) else None
    )
    # Only the API's word counts: an API without key-exclusive sessions
    # ignores the request's flag.
    session_key_exclusive_on_api = (
        isinstance(api_payload, dict) and api_payload.get("sessionKeyExclusive") is True
    )
    # Snapshot the headers, as for reconnecting: a stop sends what this
    # connection sent even if the caller later mutates them.
    stop_headers = dict(headers)

    def stop_session() -> None:
        try:
            resp = requests.delete(
                session_id_url, headers=stop_headers, timeout=DEFAULT_HTTP_TIMEOUT
            )
            resp.raise_for_status()
        except requests.RequestException as e:
            raise InterfaceError(f"Failed to stop SQL session {session_id}: {e}") from e

    return connect_direct(
        uri=http_to_ws(session_uri),
        headers=headers,
        read_timeout=read_timeout,
        results_format=results_format,
        data_compression=data_compression,
        geometry_representation=geometry_representation,
        cancel_event=cancel_event,
        session_id=session_id,
        stale_query_probe_seconds=stale_query_probe_seconds,
        session_fallback=session_fallback,
        reconnect_timeout_seconds=reconnect_timeout_seconds,
        session_key=session_key_on_api,
        session_stopper=stop_session,
        session_key_exclusive=session_key_exclusive_on_api,
        require_execution_ownership=require_execution_ownership,
    )


def _check_cancelled(cancel_event: Union[threading.Event, None]) -> None:
    """Raise InterfaceError if the cancel event is set."""
    if cancel_event is not None and cancel_event.is_set():
        raise InterfaceError("Connection cancelled by caller")


def http_to_ws(uri: str) -> str:
    """Converts an HTTP URI to a WebSocket URI."""
    parsed = urllib.parse.urlparse(uri)
    for from_scheme, to_scheme in [("http", "ws"), ("https", "wss")]:
        if parsed.scheme == from_scheme:
            parsed = parsed._replace(scheme=to_scheme)
    return str(urllib.parse.urlunparse(parsed))


def connect_direct(
    uri: str,
    protocol: Version = PROTOCOL_VERSION,
    headers: Union[Dict[str, str], None] = None,
    read_timeout: float = DEFAULT_READ_TIMEOUT_SECONDS,
    results_format: Union[ResultsFormat, None] = None,
    data_compression: Union[DataCompression, None] = None,
    geometry_representation: Union[GeometryRepresentation, None] = None,
    cancel_event: Union[threading.Event, None] = None,
    session_id: str | None = None,
    stale_query_probe_seconds: Union[float, None] = DEFAULT_STALE_QUERY_PROBE_SECONDS,
    session_fallback: str | None = None,
    reconnect_timeout_seconds: Union[float, None] = DEFAULT_RECONNECT_TIMEOUT_SECONDS,
    session_key: str | None = None,
    session_stopper: Union[Callable[[], None], None] = None,
    session_key_exclusive: bool = False,
    require_execution_ownership: bool = False,
) -> Connection:
    """Connect to a SQL session's WebSocket endpoint directly.

    After losing its WebSocket, the returned connection reconnects to the same
    endpoint by itself, with the same headers, honouring ``cancel_event`` (see
    ``reconnect_timeout_seconds``).

    :param stale_query_probe_seconds: See :func:`connect`.
    :param session_fallback: See :attr:`Connection.session_fallback`.
    :param reconnect_timeout_seconds: See :func:`connect`.
    :param session_key: See :attr:`Connection.session_key`.
    :param session_stopper: Asks the API to stop the SQL session; see
        :meth:`Connection.stop_session`. ``connect()`` supplies it. Without it,
        the connection can't stop its session.
    :param session_key_exclusive: See :attr:`Connection.session_key_exclusive`.
    :param require_execution_ownership: Require SQL-session ownership support before
        sending any SQL. Such connections require a claim on execute and attach.
    """
    uri_with_protocol = f"{uri}/{protocol}"
    ssl_context = ssl.create_default_context()
    ssl_context.load_verify_locations(certifi.where())

    def open_ws(
        headers: Union[Dict[str, str], None], open_timeout: float
    ) -> websockets.sync.client.ClientConnection:
        _check_cancelled(cancel_event)
        logging.info("Connecting to SQL session at %s ...", uri_with_protocol)
        return websockets.sync.client.connect(
            uri=uri_with_protocol,
            additional_headers=headers,
            max_size=MAX_MESSAGE_SIZE,
            open_timeout=open_timeout,
            close_timeout=DEFAULT_CLOSE_TIMEOUT_SECONDS,
            ssl=ssl_context,
            subprotocols=(
                [Subprotocol(OWNERSHIP_SUBPROTOCOL)]
                if require_execution_ownership
                else None
            ),
            logger=(
                _OwnershipTransportLogger(logging.getLogger("websockets.client"))
                if require_execution_ownership
                else None
            ),
        )

    @tenacity.retry(
        stop=tenacity.stop_after_attempt(5),
        wait=tenacity.wait_exponential(multiplier=1, min=1, max=5),
        retry=tenacity.retry_if_exception_type(
            (
                ConnectionRefusedError,
                ConnectionResetError,
                TimeoutError,
                websockets.exceptions.InvalidHandshake,
            )
        ),
        before_sleep=lambda _: _check_cancelled(cancel_event),
        reraise=True,
    )
    def ws_connect() -> websockets.sync.client.ClientConnection:
        return open_ws(headers, DEFAULT_HTTP_TIMEOUT)

    try:
        ws = ws_connect()
    except InterfaceError:
        raise
    except Exception as e:
        raise InterfaceError("Failed to connect to SQL session!") from e

    # Snapshot a dict of headers, so a reconnect sends what this connection
    # sent even if the caller later mutates it.
    reconnect_headers = dict(headers) if isinstance(headers, dict) else headers

    def open_transport(timeout: float) -> websockets.sync.client.ClientConnection:
        # A single attempt: the connection retries until its own deadline.
        # Straight to the same session's WebSocket: connect() resolves the
        # session through the REST API, which could start a new session when
        # this one is gone. A dead session must fail fast instead.
        try:
            return open_ws(reconnect_headers, min(DEFAULT_HTTP_TIMEOUT, timeout))
        except websockets.exceptions.InvalidStatus as e:
            status = e.response.status_code
            if 400 <= status < 500 and status not in (408, 429):
                # Gone, or no longer authorized: retrying can't help.
                raise InterfaceError(
                    f"SQL session refused the connection (HTTP {status})"
                ) from e
            raise

    return Connection(
        ws,
        read_timeout=read_timeout,
        results_format=results_format,
        data_compression=data_compression,
        geometry_representation=geometry_representation,
        session_id=session_id,
        stale_query_probe_seconds=stale_query_probe_seconds,
        session_fallback=session_fallback,
        transport_factory=open_transport,
        reconnect_timeout_seconds=reconnect_timeout_seconds,
        session_key=session_key,
        session_stopper=session_stopper,
        session_key_exclusive=session_key_exclusive,
        require_execution_ownership=require_execution_ownership,
    )
