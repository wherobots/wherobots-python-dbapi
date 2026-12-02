"""Tests for the connect() and connect_direct() driver functions."""

import logging
import threading
import time
from importlib import metadata
from unittest.mock import MagicMock, patch

import pytest
import requests
from websockets.client import ClientProtocol
from websockets.uri import parse_uri

from wherobots.db.constants import DEFAULT_CLOSE_TIMEOUT_SECONDS
from wherobots.db.driver import (
    DEFAULT_HTTP_TIMEOUT,
    _check_cancelled,
    connect,
    connect_direct,
)
from wherobots.db.errors import InterfaceError
from wherobots.db.region import Region
from wherobots.db.runtime import Runtime

# The version DBAPI stamps into its X-Wherobots-Client hop, resolved the same
# way as gen_user_agent_header().
DBAPI_VERSION = metadata.version("wherobots-python-dbapi")


def _run_connect(mock_post, mock_get, **connect_kwargs):
    """Drive a successful connect() and return the kwargs passed to requests.post."""
    kwargs, _ = _run_connect_full(mock_post, mock_get, **connect_kwargs)
    return kwargs


def _redirect(status_code, headers=None):
    response = MagicMock()
    response.status_code = status_code
    response.headers = headers or {}
    return response


def _mock_ready_session(
    mock_post,
    mock_get,
    session_url=None,
    redirect_headers=None,
    history=None,
    api_payload=None,
):
    """Answer the session request with a followed 303 and a READY status.

    ``redirect_headers`` are the headers of the API's 303 answer, which
    `requests` keeps in the final response's history; ``history`` replaces
    that whole history. ``api_payload`` is the session's stored request.
    """
    post_resp = MagicMock()
    post_resp.status_code = 200
    post_resp.url = session_url or "https://api.example.com/sql/session/test-id"
    post_resp.raise_for_status = MagicMock()
    post_resp.headers = {}
    post_resp.history = (
        history if history is not None else [_redirect(303, redirect_headers)]
    )
    mock_post.return_value = post_resp

    get_resp = MagicMock()
    get_resp.status_code = 200
    get_resp.raise_for_status = MagicMock()
    get_resp.json.return_value = {
        "status": "READY",
        "appMeta": {"url": "https://compute.example.com/sql/org/session-id"},
    }
    if api_payload is not None:
        get_resp.json.return_value["apiPayload"] = api_payload
    mock_get.return_value = get_resp


def _run_connect_full(
    mock_post,
    mock_get,
    session_url=None,
    redirect_headers=None,
    history=None,
    api_payload=None,
    **connect_kwargs,
):
    """Drive a successful connect().

    Returns a tuple of (kwargs passed to requests.post, kwargs passed to the
    patched connect_direct) so tests can assert on both the HTTP POST and the
    WebSocket upgrade path.
    """
    _mock_ready_session(
        mock_post, mock_get, session_url, redirect_headers, history, api_payload
    )

    with patch("wherobots.db.driver.connect_direct") as mock_cd:
        mock_cd.return_value = MagicMock()
        connect(api_key="test-key", **connect_kwargs)
        _, cd_kwargs = mock_cd.call_args

    _, post_kwargs = mock_post.call_args
    return post_kwargs, cd_kwargs


class TestConnectEnvironmentPresets:
    """Presets reach the API only when asked for."""

    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_presets_are_sent_in_the_body(self, mock_post, mock_get):
        kwargs = _run_connect(
            mock_post,
            mock_get,
            environment_preset_id="preset-1",
            environment_override_preset_id="override-1",
        )
        assert kwargs["json"]["environmentPresetId"] == "preset-1"
        assert kwargs["json"]["environmentOverridePresetId"] == "override-1"

    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_omitted_presets_leave_the_body_unchanged(self, mock_post, mock_get):
        kwargs = _run_connect(mock_post, mock_get)
        assert kwargs["json"] == {
            "runtimeId": None,
            "shutdownAfterInactiveSeconds": None,
            "version": None,
            "sessionType": "multi",
        }

    @pytest.mark.parametrize(
        ("param", "field"),
        [
            ("environment_preset_id", "environmentPresetId"),
            ("environment_override_preset_id", "environmentOverridePresetId"),
        ],
    )
    @pytest.mark.parametrize("value", [None, ""])
    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_each_unset_preset_is_omitted(
        self, mock_post, mock_get, param, field, value
    ):
        """An empty ID means the default, so it must not change session reuse."""
        kwargs = _run_connect(mock_post, mock_get, **{param: value})
        assert field not in kwargs["json"]

    @pytest.mark.parametrize(
        ("param", "field"),
        [
            ("environment_preset_id", "environmentPresetId"),
            ("environment_override_preset_id", "environmentOverridePresetId"),
        ],
    )
    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_each_preset_is_sent_alone(self, mock_post, mock_get, param, field):
        kwargs = _run_connect(mock_post, mock_get, **{param: "p-1"})
        assert kwargs["json"][field] == "p-1"
        assert (
            len(
                {"environmentPresetId", "environmentOverridePresetId"}
                & kwargs["json"].keys()
            )
            == 1
        )


class TestConnectSessionKey:
    """session_key reaches the API, and the API's fallback reaches the caller."""

    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_session_key_is_sent_in_the_body(self, mock_post, mock_get):
        kwargs = _run_connect(mock_post, mock_get, session_key="waldo:chat-1")
        assert kwargs["json"]["sessionKey"] == "waldo:chat-1"

    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_omitted_session_key_is_not_sent(self, mock_post, mock_get):
        kwargs = _run_connect(mock_post, mock_get)
        assert "sessionKey" not in kwargs["json"]

    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_session_key_exclusive_is_sent_in_the_body(self, mock_post, mock_get):
        kwargs = _run_connect(
            mock_post, mock_get, session_key="dbt-run-1", session_key_exclusive=True
        )
        assert kwargs["json"]["sessionKey"] == "dbt-run-1"
        assert kwargs["json"]["sessionKeyExclusive"] is True

    @pytest.mark.parametrize("session_key", ["dbt-run-1", None])
    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_session_key_exclusive_is_not_sent_unless_asked_for(
        self, mock_post, mock_get, session_key
    ):
        """A request without it is the same as before it existed."""
        kwargs = _run_connect(mock_post, mock_get, session_key=session_key)
        assert "sessionKeyExclusive" not in kwargs["json"]

    @patch("wherobots.db.driver.requests.post")
    def test_session_key_exclusive_requires_a_session_key(self, mock_post):
        with pytest.raises(ValueError, match="session_key"):
            connect(api_key="test-key", session_key_exclusive=True)
        mock_post.assert_not_called()

    @pytest.mark.parametrize(
        ("redirect_headers", "fallback"),
        [
            ({"X-Wherobots-Sql-Session-Fallback": "quota"}, "quota"),
            ({}, None),
        ],
        ids=["fallback", "own session"],
    )
    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_the_apis_fallback_reaches_the_connection(
        self, mock_post, mock_get, redirect_headers, fallback
    ):
        _, cd_kwargs = _run_connect_full(
            mock_post,
            mock_get,
            redirect_headers=redirect_headers,
            session_key="waldo:chat-2",
        )
        assert cd_kwargs["session_fallback"] == fallback

    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_the_fallback_is_read_past_an_earlier_redirect(self, mock_post, mock_get):
        """A 307 to a canonical endpoint before the API's 303 hides nothing."""
        _, cd_kwargs = _run_connect_full(
            mock_post,
            mock_get,
            history=[
                _redirect(307),
                _redirect(303, {"X-Wherobots-Sql-Session-Fallback": "quota"}),
            ],
        )
        assert cd_kwargs["session_fallback"] == "quota"

    @patch("wherobots.db.driver.websockets.sync.client.connect")
    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_the_connection_gets_the_session_and_fallback(
        self, mock_post, mock_get, mock_ws
    ):
        """Through the real connect_direct, not around it."""
        _mock_ready_session(
            mock_post,
            mock_get,
            redirect_headers={"X-Wherobots-Sql-Session-Fallback": "quota"},
        )
        mock_ws.return_value = MagicMock()
        with patch("wherobots.db.driver.Connection") as mock_conn:
            connect(api_key="test-key", session_key="waldo:chat-2")
        _, conn_kwargs = mock_conn.call_args
        assert conn_kwargs["session_id"] == "test-id"
        assert conn_kwargs["session_fallback"] == "quota"


class TestStopSession:
    """connect() hands the connection the session's key and a way to stop it."""

    @pytest.mark.parametrize(
        ("api_payload", "session_key"),
        [
            ({"sessionKey": "dbt-run-1", "sessionType": "multi"}, "dbt-run-1"),
            ({"sessionKey": None}, None),
            ({}, None),
            (None, None),
        ],
        ids=["keyed", "keyless", "no key field", "no stored request"],
    )
    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_the_key_the_api_stored_reaches_the_connection(
        self, mock_post, mock_get, api_payload, session_key
    ):
        _, cd_kwargs = _run_connect_full(
            mock_post, mock_get, api_payload=api_payload, session_key="dbt-run-1"
        )
        assert cd_kwargs["session_key"] == session_key

    @pytest.mark.parametrize(
        ("api_payload", "exclusive"),
        [
            ({"sessionKey": "dbt-run-1", "sessionKeyExclusive": True}, True),
            ({"sessionKey": "dbt-run-1", "sessionKeyExclusive": False}, False),
            ({"sessionKey": "dbt-run-1", "sessionKeyExclusive": "true"}, False),
            ({"sessionKey": "dbt-run-1"}, False),
            (None, False),
        ],
        ids=[
            "kept to its key",
            "not kept",
            "not a boolean",
            "older API",
            "no stored request",
        ],
    )
    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_whether_the_api_keeps_the_session_to_its_key_reaches_the_connection(
        self, mock_post, mock_get, api_payload, exclusive
    ):
        """Only the API's word counts, never what the request asked for: an
        API without key-exclusive sessions ignores the request's flag."""
        _, cd_kwargs = _run_connect_full(
            mock_post,
            mock_get,
            api_payload=api_payload,
            session_key="dbt-run-1",
            session_key_exclusive=True,
        )
        assert cd_kwargs["session_key_exclusive"] is exclusive

    @patch("wherobots.db.driver.requests.delete")
    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_the_stopper_deletes_the_session_with_the_connect_headers(
        self, mock_post, mock_get, mock_delete
    ):
        _, cd_kwargs = _run_connect_full(mock_post, mock_get)
        mock_delete.assert_not_called()
        cd_kwargs["session_stopper"]()
        mock_delete.assert_called_once()
        args, kwargs = mock_delete.call_args
        assert args == ("https://api.example.com/sql/session/test-id",)
        assert kwargs["headers"]["X-API-Key"] == "test-key"
        assert kwargs["timeout"] == DEFAULT_HTTP_TIMEOUT

    @pytest.mark.parametrize(
        "failure",
        [requests.HTTPError("404 Client Error"), requests.ConnectionError("down")],
        ids=["refused", "unreachable"],
    )
    @patch("wherobots.db.driver.requests.delete")
    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_a_failed_stop_is_an_interface_error_naming_the_session(
        self, mock_post, mock_get, mock_delete, failure
    ):
        _, cd_kwargs = _run_connect_full(mock_post, mock_get)
        if isinstance(failure, requests.HTTPError):
            mock_delete.return_value.raise_for_status.side_effect = failure
        else:
            mock_delete.side_effect = failure
        with pytest.raises(InterfaceError, match="test-id"):
            cd_kwargs["session_stopper"]()

    @patch("wherobots.db.driver.websockets.sync.client.connect")
    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_the_connection_gets_the_key_and_the_stopper(
        self, mock_post, mock_get, mock_ws
    ):
        """Through the real connect_direct, not around it."""
        _mock_ready_session(
            mock_post,
            mock_get,
            api_payload={"sessionKey": "k", "sessionKeyExclusive": True},
        )
        mock_ws.return_value = MagicMock()
        with patch("wherobots.db.driver.Connection") as mock_conn:
            connect(api_key="test-key", session_key="k", session_key_exclusive=True)
        _, conn_kwargs = mock_conn.call_args
        assert conn_kwargs["session_key"] == "k"
        assert conn_kwargs["session_key_exclusive"] is True
        assert callable(conn_kwargs["session_stopper"])


class TestConnectRegionRuntime:
    """region/runtime accept enum|str and are omitted when not provided."""

    @pytest.mark.parametrize("suffix", ["", "/", "/?ignored=value"])
    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_session_id_is_derived_from_status_url(self, mock_post, mock_get, suffix):
        _, kwargs = _run_connect_full(
            mock_post,
            mock_get,
            session_url="https://api.example.com/sql/session/test-id" + suffix,
        )
        assert kwargs["session_id"] == "test-id"

    @pytest.mark.parametrize("probe_seconds", [None, 5.0])
    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_stale_query_probe_seconds_is_forwarded(
        self, mock_post, mock_get, probe_seconds
    ):
        _, kwargs = _run_connect_full(
            mock_post, mock_get, stale_query_probe_seconds=probe_seconds
        )
        assert kwargs["stale_query_probe_seconds"] == probe_seconds

    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_stale_query_probes_default_to_30_seconds(self, mock_post, mock_get):
        _, kwargs = _run_connect_full(mock_post, mock_get)
        assert kwargs["stale_query_probe_seconds"] == 30.0

    @pytest.mark.parametrize("reconnect_seconds", [None, 5.0])
    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_reconnect_timeout_seconds_is_forwarded(
        self, mock_post, mock_get, reconnect_seconds
    ):
        _, kwargs = _run_connect_full(
            mock_post, mock_get, reconnect_timeout_seconds=reconnect_seconds
        )
        assert kwargs["reconnect_timeout_seconds"] == reconnect_seconds

    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_reconnecting_defaults_to_60_seconds(self, mock_post, mock_get):
        _, kwargs = _run_connect_full(mock_post, mock_get)
        assert kwargs["reconnect_timeout_seconds"] == 60.0

    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_omitted_region_runtime_not_sent(self, mock_post, mock_get):
        """Omitting region/runtime sends no value so the API applies the org default."""
        kwargs = _run_connect(mock_post, mock_get)
        # `requests` drops query params that are None, so region is not sent.
        assert kwargs["params"]["region"] is None
        assert kwargs["json"]["runtimeId"] is None

    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_enum_region_runtime_serialized(self, mock_post, mock_get):
        """Enum values serialize to their string form."""
        kwargs = _run_connect(
            mock_post, mock_get, region=Region.AWS_US_WEST_2, runtime=Runtime.TINY
        )
        assert kwargs["params"]["region"] == "aws-us-west-2"
        assert kwargs["json"]["runtimeId"] == "tiny"

    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_string_region_runtime_passthrough(self, mock_post, mock_get):
        """Raw strings (e.g. BYOC regions) are passed through untouched."""
        kwargs = _run_connect(
            mock_post, mock_get, region="byoc-acme-us-east-1", runtime="x-large"
        )
        assert kwargs["params"]["region"] == "byoc-acme-us-east-1"
        assert kwargs["json"]["runtimeId"] == "x-large"


class TestCheckCancelled:
    def test_none_event_is_noop(self):
        _check_cancelled(None)

    def test_unset_event_is_noop(self):
        event = threading.Event()
        _check_cancelled(event)

    def test_set_event_raises(self):
        event = threading.Event()
        event.set()
        with pytest.raises(InterfaceError, match="cancelled by caller"):
            _check_cancelled(event)


class TestConnectCancelEvent:
    @patch("wherobots.db.driver.requests.post")
    def test_cancel_before_post(self, mock_post):
        """cancel_event set before connect() should raise immediately without making HTTP calls."""
        cancel = threading.Event()
        cancel.set()

        with pytest.raises(InterfaceError, match="cancelled by caller"):
            connect(api_key="test-key", cancel_event=cancel)

        mock_post.assert_not_called()

    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_cancel_during_polling(self, mock_post, mock_get):
        """cancel_event set during session polling should abort the retry loop."""
        # POST succeeds with redirect
        post_resp = MagicMock()
        post_resp.status_code = 200
        post_resp.url = "https://api.example.com/sql/session/test-id"
        post_resp.raise_for_status = MagicMock()
        post_resp.history = []
        post_resp.headers = {}
        mock_post.return_value = post_resp

        # GET returns INITIALIZING (triggers TryAgain)
        get_resp = MagicMock()
        get_resp.status_code = 200
        get_resp.raise_for_status = MagicMock()
        get_resp.json.return_value = {"status": "INITIALIZING"}
        mock_get.return_value = get_resp

        cancel = threading.Event()

        # Set cancel after a short delay (during polling)
        def set_cancel():
            time.sleep(0.1)
            cancel.set()

        t = threading.Thread(target=set_cancel)
        t.start()

        with pytest.raises(InterfaceError, match="cancelled by caller"):
            connect(api_key="test-key", cancel_event=cancel, wait_timeout=10)

        t.join()

    @patch("wherobots.db.driver.requests.post")
    def test_http_timeout_on_post(self, mock_post):
        """requests.post should be called with a timeout."""
        post_resp = MagicMock()
        post_resp.status_code = 401
        post_resp.raise_for_status.side_effect = requests.HTTPError(response=post_resp)
        post_resp.json.side_effect = requests.JSONDecodeError("", "", 0)
        mock_post.return_value = post_resp

        with pytest.raises(InterfaceError, match="Failed to create SQL session"):
            connect(api_key="test-key")

        _, kwargs = mock_post.call_args
        assert kwargs["timeout"] == DEFAULT_HTTP_TIMEOUT

    @patch("wherobots.db.driver.requests.post")
    def test_session_error_keeps_suggestion(self, mock_post):
        """A refused session's error relays the API's suggestion."""
        post_resp = MagicMock()
        post_resp.status_code = 403
        post_resp.raise_for_status.side_effect = requests.HTTPError(response=post_resp)
        post_resp.json.return_value = {
            "errors": [
                {
                    "message": "Insufficient Quota",
                    "details": "The total requested cpu exceed the quota",
                    "suggestion": "Contact us to request a quota increase.",
                }
            ]
        }
        mock_post.return_value = post_resp

        with pytest.raises(InterfaceError) as exc_info:
            connect(api_key="test-key")

        assert str(exc_info.value) == (
            "Failed to create SQL session: Insufficient Quota: The total "
            "requested cpu exceed the quota. Contact us to request a quota increase."
        )

    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_http_timeout_on_get(self, mock_post, mock_get):
        """requests.get in the polling loop should be called with a timeout."""
        post_resp = MagicMock()
        post_resp.status_code = 200
        post_resp.url = "https://api.example.com/sql/session/test-id"
        post_resp.raise_for_status = MagicMock()
        post_resp.history = []
        post_resp.headers = {}
        mock_post.return_value = post_resp

        get_resp = MagicMock()
        get_resp.status_code = 200
        get_resp.raise_for_status = MagicMock()
        get_resp.json.return_value = {
            "status": "READY",
            "appMeta": {"url": "https://compute.example.com/sql/org/session-id"},
        }
        mock_get.return_value = get_resp

        # Patch connect_direct to avoid actual WebSocket connection
        with patch("wherobots.db.driver.connect_direct") as mock_cd:
            mock_cd.return_value = MagicMock()
            connect(api_key="test-key")

        _, kwargs = mock_get.call_args
        assert kwargs["timeout"] == DEFAULT_HTTP_TIMEOUT

    @patch("wherobots.db.driver.requests.post")
    def test_connect_without_cancel_event(self, mock_post):
        """connect() without cancel_event should work as before (backward compat)."""
        post_resp = MagicMock()
        post_resp.status_code = 401
        post_resp.raise_for_status.side_effect = requests.HTTPError(response=post_resp)
        post_resp.json.side_effect = requests.JSONDecodeError("", "", 0)
        mock_post.return_value = post_resp

        with pytest.raises(InterfaceError):
            connect(api_key="test-key")


class TestConnectDirectCancelEvent:
    @patch("wherobots.db.driver.websockets.sync.client.connect")
    def test_cancel_before_ws_connect(self, mock_ws):
        cancel = threading.Event()
        cancel.set()

        with pytest.raises(InterfaceError, match="cancelled by caller"):
            connect_direct(
                uri="wss://compute.example.com/sql/org/session-id",
                cancel_event=cancel,
            )

        mock_ws.assert_not_called()


class TestConnectDirectWebSocket:
    @patch("wherobots.db.driver.websockets.sync.client.connect")
    def test_required_ownership_rejects_older_server_before_submission(self, mock_ws):
        ws = mock_ws.return_value
        ws.subprotocol = None

        with pytest.raises(
            InterfaceError, match="does not support execution ownership"
        ):
            connect_direct(
                uri="wss://compute.example.com/sql/org/session-id",
                require_execution_ownership=True,
            )

        assert mock_ws.call_args.kwargs["subprotocols"] == [
            "wherobots.execution-ownership.v1"
        ]
        assert not mock_ws.call_args.kwargs["logger"].isEnabledFor(logging.DEBUG)
        ws.socket.shutdown.assert_called_once()
        ws.socket.close.assert_called_once()
        ws.close.assert_not_called()
        ws.send.assert_not_called()

    @patch("wherobots.db.driver.websockets.sync.client.connect")
    def test_close_handshake_is_bounded(self, mock_ws):
        from websockets.exceptions import ConnectionClosedOK

        ws = MagicMock()
        ws.recv.side_effect = ConnectionClosedOK(None, None)
        mock_ws.return_value = ws
        conn = connect_direct(uri="wss://compute.example.com/sql/org/session-id")
        conn.close()
        _, kwargs = mock_ws.call_args
        assert kwargs["close_timeout"] == DEFAULT_CLOSE_TIMEOUT_SECONDS


def _send_handshake_request(*, uri, additional_headers, logger, **_):
    """Stand-in for websockets' connect that sends its real handshake request.

    ``ClientProtocol.send_request`` is where websockets traces each request
    header at DEBUG, so this exercises the same logging the real connect does.
    """
    protocol = ClientProtocol(parse_uri(uri), logger=logger)
    request = protocol.connect()
    request.headers.update(additional_headers)
    protocol.send_request(request)
    return MagicMock()


SECRET = "s3cr3t-credential-value"


class TestCredentialsStayOutOfDebugLogs:
    def test_unfiltered_handshake_trace_exposes_headers(self, caplog):
        caplog.set_level(logging.DEBUG)
        _send_handshake_request(
            uri="wss://compute.example.com/sql/org/session-id",
            additional_headers={"X-API-Key": SECRET},
            logger=None,
        )
        assert SECRET in caplog.text

    @pytest.mark.parametrize(
        "headers",
        [{"X-API-Key": SECRET}, {"Authorization": f"Bearer {SECRET}"}],
        ids=["api key", "token"],
    )
    @pytest.mark.parametrize("require_execution_ownership", [False, True])
    def test_connect_direct(self, caplog, headers, require_execution_ownership):
        caplog.set_level(logging.DEBUG)
        with (
            patch(
                "wherobots.db.driver.websockets.sync.client.connect",
                side_effect=_send_handshake_request,
            ),
            patch("wherobots.db.driver.Connection"),
        ):
            connect_direct(
                uri="wss://compute.example.com/sql/org/session-id",
                headers=headers,
                require_execution_ownership=require_execution_ownership,
            )
        assert SECRET not in caplog.text

    @pytest.mark.parametrize(
        "credential",
        [{"api_key": SECRET}, {"token": SECRET}],
        ids=["api key", "token"],
    )
    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_connect(self, mock_post, mock_get, caplog, credential):
        caplog.set_level(logging.DEBUG)
        _mock_ready_session(mock_post, mock_get)
        with (
            patch(
                "wherobots.db.driver.websockets.sync.client.connect",
                side_effect=_send_handshake_request,
            ),
            patch("wherobots.db.driver.Connection"),
        ):
            connect(**credential)
        assert SECRET not in caplog.text


class TestWherobotsClientHeader:
    """connect() emits/appends the shared X-Wherobots-Client hop.

    The header is an ordered, append-only, comma-separated list of hops; each
    component appends its own `client=<token>;ver=<v>` hop on the right. DBAPI
    appends `client=dbapi;ver=<version>`.
    """

    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_appends_dbapi_hop_to_inbound_chain(self, mock_post, mock_get):
        """An inbound X-Wherobots-Client chain gets the dbapi hop appended on the right."""
        inbound = "client=claude-web, client=mcp;ver=0.9"
        post_kwargs = _run_connect(
            mock_post,
            mock_get,
            extra_headers={"X-Wherobots-Client": inbound},
        )
        assert post_kwargs["headers"]["X-Wherobots-Client"] == (
            f"{inbound}, client=dbapi;ver={DBAPI_VERSION}"
        )

    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_sets_dbapi_hop_when_no_inbound_chain(self, mock_post, mock_get):
        """With no inbound chain the header is exactly the dbapi hop."""
        post_kwargs = _run_connect(mock_post, mock_get)
        assert (
            post_kwargs["headers"]["X-Wherobots-Client"]
            == f"client=dbapi;ver={DBAPI_VERSION}"
        )

    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_appends_case_insensitively(self, mock_post, mock_get):
        """A differently-cased inbound header is matched and collapsed to one canonical header."""
        inbound = "client=claude-web"
        post_kwargs = _run_connect(
            mock_post,
            mock_get,
            extra_headers={"x-wherobots-client": inbound},
        )
        headers = post_kwargs["headers"]
        # No differently-cased duplicate remains (would send two HTTP headers).
        client_keys = [k for k in headers if k.lower() == "x-wherobots-client"]
        assert client_keys == ["X-Wherobots-Client"]
        assert headers["X-Wherobots-Client"] == (
            f"{inbound}, client=dbapi;ver={DBAPI_VERSION}"
        )

    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_forwards_arbitrary_extra_headers(self, mock_post, mock_get):
        """Arbitrary extra_headers keys are merged into the request headers."""
        post_kwargs = _run_connect(
            mock_post,
            mock_get,
            extra_headers={"X-Trace-Id": "abc-123", "X-Custom": "yes"},
        )
        assert post_kwargs["headers"]["X-Trace-Id"] == "abc-123"
        assert post_kwargs["headers"]["X-Custom"] == "yes"

    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_extra_headers_do_not_override_auth(self, mock_post, mock_get):
        """The advisory header must never clobber the auth header."""
        post_kwargs = _run_connect(
            mock_post,
            mock_get,
            extra_headers={"X-Wherobots-Client": "client=claude-web"},
        )
        # api_key auth is set by _run_connect; extra_headers must not remove it.
        assert post_kwargs["headers"]["X-API-Key"] == "test-key"

    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_extra_headers_cannot_spoof_api_key(self, mock_post, mock_get):
        """A hostile X-API-Key in extra_headers cannot override the real api_key.

        Auth headers are applied *after* extra_headers is merged, so the real
        credential always wins. This is the security invariant: the advisory
        header path can never be used to inject or swap credentials.
        """
        # _run_connect passes api_key="test-key"; try to spoof it via extra_headers.
        post_kwargs = _run_connect(
            mock_post,
            mock_get,
            extra_headers={"X-API-Key": "evil-key"},
        )
        assert post_kwargs["headers"]["X-API-Key"] == "test-key"

    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_extra_headers_cannot_spoof_bearer_token(self, mock_post, mock_get):
        """A hostile Authorization in extra_headers cannot override the real token."""
        post_resp = MagicMock()
        post_resp.status_code = 200
        post_resp.url = "https://api.example.com/sql/session/test-id"
        post_resp.raise_for_status = MagicMock()
        post_resp.history = []
        post_resp.headers = {}
        mock_post.return_value = post_resp

        get_resp = MagicMock()
        get_resp.status_code = 200
        get_resp.raise_for_status = MagicMock()
        get_resp.json.return_value = {
            "status": "READY",
            "appMeta": {"url": "https://compute.example.com/sql/org/session-id"},
        }
        mock_get.return_value = get_resp

        with patch("wherobots.db.driver.connect_direct") as mock_cd:
            mock_cd.return_value = MagicMock()
            connect(
                token="real-token",
                extra_headers={"Authorization": "Bearer evil-token"},
            )

        _, post_kwargs = mock_post.call_args
        assert post_kwargs["headers"]["Authorization"] == "Bearer real-token"

    @patch("wherobots.db.driver.requests.get")
    @patch("wherobots.db.driver.requests.post")
    def test_ws_upgrade_carries_appended_header(self, mock_post, mock_get):
        """The appended X-Wherobots-Client also flows to the WebSocket upgrade path."""
        inbound = "client=claude-web, client=mcp;ver=0.9"
        _post_kwargs, cd_kwargs = _run_connect_full(
            mock_post,
            mock_get,
            extra_headers={"X-Wherobots-Client": inbound},
        )
        assert cd_kwargs["headers"]["X-Wherobots-Client"] == (
            f"{inbound}, client=dbapi;ver={DBAPI_VERSION}"
        )

    @patch("wherobots.db.driver.websockets.sync.client.connect")
    def test_connect_direct_forwards_headers_to_ws(self, mock_ws):
        """connect_direct forwards headers verbatim to the websocket upgrade."""
        headers = {"X-Wherobots-Client": f"client=dbapi;ver={DBAPI_VERSION}"}
        mock_ws.return_value = MagicMock()
        with patch("wherobots.db.driver.Connection") as mock_conn:
            mock_conn.return_value = MagicMock()
            connect_direct(
                uri="wss://compute.example.com/sql/org/session-id",
                headers=headers,
            )
        _, ws_kwargs = mock_ws.call_args
        assert ws_kwargs["additional_headers"]["X-Wherobots-Client"] == (
            f"client=dbapi;ver={DBAPI_VERSION}"
        )
