"""The Benzinga calls and transcripts streams read incrementally on last_updated.

calls and transcripts can only be sorted by start_time (the API answers
sort=last_updated with HTTP 400), so their rows arrive out of last_updated order;
live-transcripts can only be sorted by last_updated. Every stream starts from its
bookmark even when config sets no last_updated lower bound.
"""

from __future__ import annotations

import io
import typing as t
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from unittest import mock
from urllib.parse import parse_qs, urlparse

import pytest
from singer_sdk.exceptions import ConfigValidationError

from tap_massive.benzinga_streams import (
    BenzingaCallsStream,
    BenzingaLiveTranscriptsStream,
    BenzingaTranscriptsStream,
)
from tap_massive.tap import TapMassive

from .local_massive import LocalMassive
from .test_unsorted_bookmark import LocalPages

LAST_PAGE = (200, {"status": "OK", "results": [], "next_url": None})


def _bookmark(stream_cls, value: str) -> dict:
    return {
        "bookmarks": {
            stream_cls.name: {
                "replication_key": "last_updated",
                "replication_key_value": value,
            }
        }
    }


def _query(path: str) -> dict[str, list[str]]:
    return parse_qs(urlparse(path).query)


def _call(call_id: str, start_time: str, last_updated: str) -> dict:
    return {
        "benzinga_call_id": call_id,
        "call_title": f"{call_id} Q4 2026 Earnings Call",
        "start_time": start_time,
        "last_updated": last_updated,
        "status": "completed",
        "ticker": "EXMP",
    }


@pytest.fixture(autouse=True)
def no_retry_sleep() -> t.Iterator[None]:
    with mock.patch("time.sleep"):
        yield


@pytest.mark.parametrize("stream_cls", [BenzingaCallsStream, BenzingaTranscriptsStream])
def test_a_row_updated_mid_sync_is_read_again_by_the_next_run(stream_cls):
    # Pages come in start_time order. Call B is updated while the sync runs, so
    # Massive gives it a last_updated later than the sync's start; bookmarking B's
    # value would skip every row updated between the sync's start and then.
    updated_mid_sync = datetime.now(timezone.utc) + timedelta(minutes=1)
    first_page = [
        _call("A", "2026-12-21T13:00:00Z", "2026-12-21T16:05:12.120000Z"),
        _call("B", "2026-12-21T14:00:00Z", updated_mid_sync.isoformat()),
    ]
    last_page = {
        "status": "OK",
        "results": [_call("C", "2026-12-21T15:00:00Z", "2026-12-21T16:50:00Z")],
        "next_url": None,
    }
    pages = LocalPages(
        stream_cls,
        first_page,
        next_page=(200, last_page),
        state=_bookmark(stream_cls, "2026-12-21T00:00:00Z"),
    )
    with LocalMassive(pages.respond) as server:
        stream = pages.stream(server)
        sync_start = datetime.now(timezone.utc)
        with redirect_stdout(io.StringIO()):
            stream.sync(None)
        sync_end = datetime.now(timezone.utc)

    assert _query(server.paths[0])["sort"] == ["start_time.asc"]
    assert _query(server.paths[0])["last_updated.gte"] == ["2026-12-21T00:00:00+00:00"]
    bookmark = datetime.fromisoformat(
        stream.get_context_state(None)["replication_key_value"]
    )
    assert sync_start <= bookmark <= sync_end < updated_mid_sync


@pytest.mark.parametrize(
    "stream_cls",
    [BenzingaCallsStream, BenzingaTranscriptsStream, BenzingaLiveTranscriptsStream],
)
def test_a_stream_with_no_configured_lower_bound_starts_from_its_bookmark(stream_cls):
    pages = LocalPages(
        stream_cls,
        [],
        next_page=LAST_PAGE,
        state=_bookmark(stream_cls, "2026-12-21T14:30:15.123456Z"),
    )
    with LocalMassive(pages.respond) as server:
        list(pages.stream(server).get_records(None))
    assert _query(server.paths[0])["last_updated.gte"] == [
        "2026-12-21T14:30:15.123456+00:00"
    ]


def test_live_transcripts_with_no_bookmark_start_from_the_history_floor():
    pages = LocalPages(BenzingaLiveTranscriptsStream, [], next_page=LAST_PAGE)
    with LocalMassive(pages.respond) as server:
        list(pages.stream(server).get_records(None))
    query = _query(server.paths[0])
    assert query["sort"] == ["last_updated.asc"]
    assert query["last_updated.gte"] == ["2024-07-23T00:00:00+00:00"]


@pytest.mark.parametrize(
    ("stream_cls", "rejected_sort", "required_sort"),
    [
        (BenzingaCallsStream, "last_updated.asc", "start_time.asc"),
        (BenzingaTranscriptsStream, "last_updated.asc", "start_time.asc"),
        (BenzingaLiveTranscriptsStream, "start_time.asc", "last_updated.asc"),
    ],
)
def test_a_sort_the_api_rejects_is_refused_at_startup(
    stream_cls, rejected_sort, required_sort
):
    config = {
        "api_key": "k",
        stream_cls.name: {"query_params": {"sort": rejected_sort}},
    }
    with (
        mock.patch.object(
            TapMassive, "discover_streams", lambda tap: [stream_cls(tap=tap)]
        ),
        pytest.raises(ConfigValidationError, match=required_sort),
    ):
        TapMassive(config=config)


def test_a_transcript_with_no_mode_keeps_a_non_null_key_of_its_own():
    rows = [
        {
            **_call("A", "2026-12-21T13:00:00Z", "2026-12-21T13:01:00Z"),
            "status": "scheduled",
            "transcription_mode": None,
            "transcript_text": None,
        },
        {
            **_call("A", "2026-12-21T13:00:00Z", "2026-12-21T13:30:00Z"),
            "status": "in_progress",
            "transcription_mode": "live",
            "transcript_text": "Good morning.",
        },
    ]
    pages = LocalPages(BenzingaTranscriptsStream, rows, next_page=LAST_PAGE)
    with LocalMassive(pages.respond) as server:
        records = list(pages.stream(server).get_records(None))
    keys = [(r["benzinga_call_id"], r["transcription_mode"]) for r in records]
    assert keys == [("A", ""), ("A", "live")]


def test_live_transcript_rows_key_on_their_identity_not_their_update_time():
    def sentence(text: str, last_updated: str) -> dict:
        return {
            "benzinga_call_id": "6ae3ba295ba051d9855284ba",
            "benzinga_transcript_id": "780317d1-9b63-46e4-b902-51062b2a85d2",
            "last_updated": last_updated,
            "sentence": text,
            "sequence": 153,
            "status": "in_progress",
        }

    def marker(status: str, last_updated: str) -> dict:
        return {
            "benzinga_call_id": "6ae3ba295ba051d9855284ba",
            "benzinga_transcript_id": "780317d1-9b63-46e4-b902-51062b2a85d2",
            "last_updated": last_updated,
            "sentence": None,
            "sequence": None,
            "status": status,
        }

    rows = [
        marker("started", "2026-11-13T15:00:02Z"),
        sentence("In your prepared remark.", "2026-11-13T15:20:38Z"),
        sentence("In your prepared remarks.", "2026-11-13T15:20:41Z"),
        marker("live_completed", "2026-11-13T15:58:20Z"),
    ]
    pages = LocalPages(BenzingaLiveTranscriptsStream, rows, next_page=LAST_PAGE)
    with LocalMassive(pages.respond) as server:
        started, first, redelivered, completed = (
            r["_surrogate_key"] for r in pages.stream(server).get_records(None)
        )
    assert first == redelivered
    assert len({started, first, completed}) == 3
