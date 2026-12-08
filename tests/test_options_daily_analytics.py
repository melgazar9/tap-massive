"""The date-keyed options analytics streams read in date order and bookmark as they go.

A backfill cut off mid-stream resumes from the last day it reached, not from its start
date. The API defaults to newest-first, so the streams ask for date.asc themselves.
"""

from __future__ import annotations

import io
import json
from contextlib import redirect_stdout
from unittest import mock
from urllib.parse import parse_qs, urlparse

import pytest
import requests
from singer_sdk.exceptions import ConfigValidationError

from tap_massive.option_streams import (
    OptionsExposureByExpirationStream,
    OptionsExposureByStrikeStream,
    OptionsExposureByUnderlyingStream,
    OptionsGreeksStream,
    OptionsOpenInterestByContractStream,
    OptionsOpenInterestByUnderlyingStream,
)
from tap_massive.tap import TapMassive

from .local_massive import LocalMassive
from .test_unsorted_bookmark import LocalPages

STREAMS = [
    OptionsOpenInterestByContractStream,
    OptionsOpenInterestByUnderlyingStream,
    OptionsGreeksStream,
    OptionsExposureByUnderlyingStream,
    OptionsExposureByStrikeStream,
    OptionsExposureByExpirationStream,
]
START, REACHED = "2025-02-18", "2026-01-22"


def _one_day_page(stream_cls) -> list[dict]:
    """A first page long enough to pass the SDK's STATE checkpoint, all one trading day."""
    key = stream_cls.primary_keys[0]
    return [
        {key: f"ROW{i}", "date": REACHED, **_exposure_dimension(stream_cls)}
        for i in range(stream_cls.STATE_MSG_FREQUENCY + 1)
    ]


def _exposure_dimension(stream_cls):
    if stream_cls is OptionsExposureByStrikeStream:
        return {"strike_price": 270}
    if stream_cls is OptionsExposureByExpirationStream:
        return {"expiration_date": "2026-02-20"}
    return {}


@pytest.mark.parametrize("stream_cls", STREAMS)
def test_a_backfill_cut_off_mid_stream_resumes_from_the_last_day_read(stream_cls):
    bookmark = {"replication_key": "date", "replication_key_value": START}
    pages = LocalPages(
        stream_cls,
        _one_day_page(stream_cls),
        next_page=(500, {"status": "ERROR"}),
        state={"bookmarks": {stream_cls.name: bookmark}},
    )
    out = io.StringIO()
    with LocalMassive(pages.respond) as server, mock.patch("time.sleep"):
        stream = pages.stream(server)
        with redirect_stdout(out), pytest.raises(requests.exceptions.RequestException):
            stream.sync(None)

    states = [
        message["value"]
        for message in map(json.loads, filter(None, out.getvalue().splitlines()))
        if message["type"] == "STATE"
    ]
    saved = states[-1]["bookmarks"][stream_cls.name]["replication_key_value"]
    assert saved == REACHED

    unread = {
        stream_cls.primary_keys[0]: "AAPL",
        "date": REACHED,
        **_exposure_dimension(stream_cls),
    }
    resumed = LocalPages(stream_cls, [unread], (200, {"results": []}), state=states[-1])
    with LocalMassive(resumed.respond) as server:
        out = io.StringIO()
        with redirect_stdout(out):
            resumed.stream(server).sync(None)
    records = [
        m["record"]
        for m in map(json.loads, out.getvalue().splitlines())
        if m["type"] == "RECORD"
    ]
    assert records == [unread]
    assert parse_qs(urlparse(server.paths[0]).query)["date.gte"] == [REACHED]
    assert "date.gte" not in parse_qs(urlparse(server.paths[1]).query)


def _stream_with_config(stream_cls, server, query_params, state=None, **settings):
    config = {
        "api_key": "test",
        "base_url": server.url,
        stream_cls.name: {"query_params": query_params, **settings},
    }
    with mock.patch.object(
        TapMassive, "discover_streams", lambda tap: [stream_cls(tap)]
    ):
        return TapMassive(config=config, state=state).streams[stream_cls.name]


def test_date_loop_starts_on_the_checkpoint_day():
    cls = OptionsExposureByStrikeStream
    state = {
        "bookmarks": {
            cls.name: {"replication_key": "date", "replication_key_value": REACHED}
        }
    }
    with LocalMassive(lambda path: (200, {"results": []})) as server:
        stream = _stream_with_config(
            cls,
            server,
            {"date": "2026-01-20", "date__lte": REACHED},
            state,
            other_params={"loop_over_dates_gte_date": True},
        )
        list(stream.get_records(None))
    assert [parse_qs(urlparse(path).query)["date"] for path in server.paths] == [
        [REACHED]
    ]


@pytest.mark.parametrize(
    ("checkpoint", "expected_days"),
    [
        (None, ["2026-01-21", REACHED]),
        ("2026-01-20", ["2026-01-21", REACHED]),
        (REACHED, [REACHED]),
    ],
)
def test_exclusive_start_applies_to_configured_day_only(checkpoint, expected_days):
    cls = OptionsExposureByStrikeStream
    days = ["2026-01-20", "2026-01-21", REACHED]

    def respond(path):
        params = parse_qs(urlparse(path).query)
        rows = [
            {"underlying_ticker": "AAPL", "date": day, "strike_price": strike}
            for day in days
            for strike in (270, 275)
            if day > params.get("date.gt", [""])[0]
            and day >= params.get("date.gte", [""])[0]
        ]
        return 200, {"results": rows}

    state = (
        {
            "bookmarks": {
                cls.name: {
                    "replication_key": "date",
                    "replication_key_value": checkpoint,
                }
            }
        }
        if checkpoint
        else {}
    )
    with LocalMassive(respond) as server:
        stream = _stream_with_config(cls, server, {"date__gt": days[0]}, state)
        records = list(stream.get_records(None))
    assert [(r["date"], r["strike_price"]) for r in records] == [
        (day, strike) for day in expected_days for strike in (270, 275)
    ]


@pytest.mark.parametrize(
    ("stream_cls", "dimension"),
    [
        (OptionsExposureByUnderlyingStream, {}),
        (OptionsExposureByStrikeStream, {"strike_price": 270}),
        (OptionsExposureByExpirationStream, {"expiration_date": "2026-02-20"}),
    ],
)
def test_projected_exposure_records_keep_their_complete_key(stream_cls, dimension):
    row = {
        "date": REACHED,
        "underlying_ticker": "AAPL",
        **dimension,
        "gamma_exposure": 125,
        "open_interest": 300,
    }

    def respond(path):
        fields = parse_qs(urlparse(path).query)["fields"][0].split(",")
        return 200, {"results": [{key: row[key] for key in fields}]}

    with LocalMassive(respond) as server:
        stream = _stream_with_config(
            stream_cls, server, {"fields": "gamma_exposure,underlying_ticker"}
        )
        records = list(stream.get_records(None))
    assert records == [
        {
            "date": REACHED,
            "underlying_ticker": "AAPL",
            **dimension,
            "gamma_exposure": 125,
        }
    ]


@pytest.mark.parametrize("stream_cls", STREAMS)
def test_rows_are_asked_for_in_date_order_when_no_sort_is_configured(stream_cls):
    pages = LocalPages(stream_cls, [], next_page=(200, {"status": "OK", "results": []}))
    with LocalMassive(pages.respond) as server:
        list(pages.stream(server).get_records(None))
    assert parse_qs(urlparse(server.paths[0]).query)["sort"] == ["date.asc"]


@pytest.mark.parametrize("stream_cls", STREAMS)
def test_a_newest_first_sort_is_refused_at_startup(stream_cls):
    config = {"api_key": "k", stream_cls.name: {"query_params": {"sort": "date.desc"}}}
    with (
        mock.patch.object(
            TapMassive, "discover_streams", lambda tap: [stream_cls(tap=tap)]
        ),
        pytest.raises(ConfigValidationError, match="date.asc"),
    ):
        TapMassive(config=config)
