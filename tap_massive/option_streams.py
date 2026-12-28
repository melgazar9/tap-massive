"""Options stream classes for tap-massive."""

from __future__ import annotations

import copy
import json
import logging
import typing as t

from singer_sdk import typing as th
from singer_sdk.exceptions import ConfigValidationError
from singer_sdk.helpers.types import Context

from tap_massive.base_streams import (
    BaseConditionCodesStream,
    BaseCustomBarsStream,
    BaseDailyTickerSummaryStream,
    BaseExchangesStream,
    BaseIndicatorStream,
    BaseLastTradeStream,
    BasePreviousDayBarSummaryStream,
    BaseQuoteStream,
    BaseTickerPartitionStream,
    BaseTickerStream,
    BaseTradeStream,
    _NanosecondIncrementalMixin,
    _SnapshotNormalizationMixin,
)
from tap_massive.client import MassiveRestStream, OptionalTickerPartitionStream
from tap_massive.quote_snapshot_streams import (
    QuoteSnapshot1HourStream,
    QuoteSnapshot1MinuteStream,
    QuoteSnapshot1SecondStream,
    QuoteSnapshot5MinuteStream,
    QuoteSnapshot30MinuteStream,
    QuoteSnapshot30SecondStream,
    QuoteSnapshotStream,
)

OPTIONS_QUOTE_SNAPSHOT_SCHEMA = th.PropertiesList(
    th.Property("option_ticker", th.StringType),
    th.Property("underlying_ticker", th.StringType),
    th.Property("ask_exchange", th.IntegerType),
    th.Property("ask_price", th.NumberType),
    th.Property("ask_size", th.NumberType),
    th.Property("bid_exchange", th.IntegerType),
    th.Property("bid_price", th.NumberType),
    th.Property("bid_size", th.NumberType),
    th.Property("conditions", th.ArrayType(th.IntegerType)),
    th.Property("indicators", th.ArrayType(th.IntegerType)),
    th.Property("participant_timestamp", th.IntegerType),
    th.Property(
        "sequence_number",
        th.IntegerType(
            minimum=0,
            maximum=9_223_372_036_854_775_807,
        ),
    ),
    th.Property("sip_timestamp", th.IntegerType),
    th.Property("tape", th.IntegerType),
    th.Property("trf_timestamp", th.IntegerType),
    th.Property("asof_timestamp", th.IntegerType),
).to_dict()


# Binary option fields on /v3/reference/options/contracts (list and overview).
# All are absent on standard contracts; KPI-only fields are absent on equity binaries.
BINARY_OPTION_CONTRACT_PROPERTIES = (
    th.Property("type", th.StringType),
    th.Property("underlying_type", th.StringType),
    th.Property("company_ticker", th.StringType),
    th.Property("metric", th.StringType),
    th.Property("scale", th.IntegerType),
    th.Property("report_time", th.StringType),
    th.Property("reporting_period", th.StringType),
)


def _rename_to_option_ticker(row: dict, context: dict | None) -> dict:
    """Rename ticker -> option_ticker and add underlying_ticker from context."""
    if row:
        row["option_ticker"] = row.pop("ticker", None)
        row["underlying_ticker"] = (
            context.get("underlying") or context.get("underlying_ticker")
            if context
            else None
        )
    return row


class OptionsContractsStream(BaseTickerStream):
    """Stream for retrieving all options contracts."""

    name = "options_contracts"
    primary_keys = ["ticker"]
    market = "options"
    _ticker_param = "underlying_ticker"
    _boolean_flag_key = "expired"
    _set_market_query_param = False  # This endpoint doesn't accept market param
    _ticker_in_path_params = True

    schema = th.PropertiesList(
        th.Property("ticker", th.StringType),
        th.Property("contract_type", th.StringType),
        th.Property("expiration_date", th.StringType),
        th.Property("strike_price", th.NumberType),
        th.Property("underlying_ticker", th.StringType),
        th.Property("exercise_style", th.StringType),
        th.Property("shares_per_contract", th.NumberType),
        th.Property("cfi", th.StringType),
        th.Property("correction", th.IntegerType),
        th.Property("primary_exchange", th.StringType),
        th.Property(
            "additional_underlyings",
            th.ArrayType(
                th.ObjectType(
                    th.Property("amount", th.NumberType),
                    th.Property("type", th.StringType),
                    th.Property("underlying", th.StringType),
                )
            ),
        ),
        *BINARY_OPTION_CONTRACT_PROPERTIES,
    ).to_dict()

    # Prefer shared options ticker selector, then fall back to market/name defaults.
    ticker_selector_keys = ("option_tickers",)

    def _get_boolean_flag_mode(self) -> str | None:
        return (
            self.config.get("option_tickers", {})
            .get("other_params", {})
            .get(self._boolean_flag_key)
        )

    def get_url(self, context: Context = None) -> str:
        return f"{self.url_base}/v3/reference/options/contracts"

    def get_records(
        self, context: dict[str, t.Any] | None
    ) -> t.Iterable[dict[str, t.Any]]:
        """Yield contracts per underlying via the shared per-underlying cache.

        Uses get_option_contracts_for_underlying() so running this stream
        naturally warms the same L1/L2 cache that downstream streams
        (bars, snapshots, trades) read from.
        """
        underlyings = self.get_ticker_list()
        if underlyings is None:
            underlyings = [t["ticker"] for t in self._tap.get_cached_stock_tickers()]

        for underlying in underlyings:
            contracts = self._tap.get_option_contracts_for_underlying(underlying)
            for contract in contracts:
                yield contract


class ActiveOptionsContractsStream(OptionsContractsStream):
    """Stream for retrieving only active (non-expired) options contracts."""

    name = "active_options_contracts"


class OptionsTickerPartitionStream(BaseTickerPartitionStream):
    """Partitions by underlying stock ticker, fetching filtered contracts per underlying.

    Instead of caching all option contracts globally (which OOMs with expired contracts),
    this partitions by underlying stock ticker (~7000) and fetches filtered contracts
    per underlying inside get_records(). Moneyness and DTE filters are applied via
    option_tickers.other_params config.

    All subclasses automatically get option_ticker + underlying_ticker instead of ticker
    in their schemas, primary_keys, and output records via __init_subclass__ + post_process.
    """

    ticker_selector_keys = ("option_tickers",)

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        schema = cls.__dict__.get("schema")
        if schema is None:
            parent_schema = getattr(cls, "schema", None)
            if parent_schema and isinstance(parent_schema, dict):
                schema = copy.deepcopy(parent_schema)
                cls.schema = schema
        if schema and isinstance(schema, dict):
            props = schema.get("properties", {})
            if "ticker" in props and "option_ticker" not in props:
                props["option_ticker"] = props.pop("ticker")
                if "underlying_ticker" not in props:
                    props["underlying_ticker"] = {"type": ["string", "null"]}
        pks = getattr(cls, "primary_keys", None)
        if pks and "ticker" in pks:
            cls.primary_keys = ["option_ticker" if k == "ticker" else k for k in pks]

    def post_process(self, row, context=None):
        row = super().post_process(row, context)
        return _rename_to_option_ticker(row, context)

    @property
    def partitions(self) -> list[dict[str, t.Any]]:
        selected_underlyings = self.get_ticker_list()
        if selected_underlyings is not None:
            return [{"underlying": ticker} for ticker in selected_underlyings]
        return [
            {"underlying": t["ticker"]} for t in self._tap.get_cached_stock_tickers()
        ]

    def get_records(
        self, context: dict[str, t.Any] | None
    ) -> t.Iterable[dict[str, t.Any]]:
        underlying = (context or {}).get("underlying")
        if not underlying:
            return

        contracts = self._tap.get_option_contracts_for_underlying(underlying)
        if not contracts:
            logging.info(
                f"No filtered contracts for {underlying} in {self.name}, skipping."
            )
            return

        # SDK can't partition ~12.5M contracts, so state is per-underlying.
        # Example: Without reset, AAPL 150C bars to 2025-12-31 would cause AAPL 200C
        # to skip its entire history since the shared bookmark is already at 2025 for ticker AAPL.
        state = self.get_context_state(context)
        initial_bookmark = state.copy() if state else {}

        _, base_query_params, base_path_params = self._prepare_context_and_params(
            dict(context)
        )

        for contract in contracts:
            # Reset state to initial bookmark before each contract
            if state is not None:
                state.clear()
                state.update(initial_bookmark)

            contract_ctx: dict[str, t.Any] = {
                self._ticker_param: contract["ticker"],
                "underlying": underlying,
                "expired": contract.get("expired"),
                "query_params": base_query_params.copy(),
                "path_params": base_path_params.copy(),
            }
            yield from self.paginate_records(contract_ctx)


class OptionsCustomBarsStream(OptionsTickerPartitionStream, BaseCustomBarsStream):
    ohlc_include_otc = False
    status_flag_field = "expired"
    status_flag_param = "expired"
    status_flag_default = False

    def _status_flag_query_params(self) -> dict[str, t.Any]:
        return self.config.get("option_tickers", {}).get("query_params", {})

    def _resolve_status_flag(self, context: Context | None) -> bool:
        context_value = self._coerce_status_flag((context or {}).get("expired"))
        if context_value is not None:
            return context_value
        return super()._resolve_status_flag(context)

    schema = th.PropertiesList(
        th.Property("timestamp", th.DateTimeType),
        th.Property("ticker", th.StringType),
        th.Property("open", th.NumberType),
        th.Property("high", th.NumberType),
        th.Property("low", th.NumberType),
        th.Property("close", th.NumberType),
        th.Property("volume", th.NumberType),
        th.Property("vwap", th.NumberType),
        th.Property("transactions", th.IntegerType),
        th.Property("source_feed", th.StringType),
        th.Property("expired", th.BooleanType),
    ).to_dict()


class OptionsContractOverviewStream(OptionsTickerPartitionStream):
    """Stream for retrieving detailed information about options contracts."""

    name = "options_contract_overview"
    primary_keys = ["ticker"]

    schema = th.PropertiesList(
        th.Property("ticker", th.StringType),
        th.Property("contract_type", th.StringType),
        th.Property("exercise_style", th.StringType),
        th.Property("expiration_date", th.StringType),
        th.Property("strike_price", th.NumberType),
        th.Property("shares_per_contract", th.NumberType),
        th.Property("underlying_ticker", th.StringType),
        th.Property("primary_exchange", th.StringType),
        th.Property("cfi", th.StringType),
        th.Property("correction", th.IntegerType),
        th.Property(
            "additional_underlyings",
            th.ArrayType(
                th.ObjectType(
                    th.Property("amount", th.NumberType),
                    th.Property("type", th.StringType),
                    th.Property("underlying", th.StringType),
                )
            ),
        ),
        *BINARY_OPTION_CONTRACT_PROPERTIES,
    ).to_dict()

    def get_url(self, context: Context) -> str:
        ticker = context.get(self._ticker_param)
        return f"{self.url_base}/v3/reference/options/contracts/{ticker}"


class OptionsContractSnapshotStream(
    _SnapshotNormalizationMixin, OptionsTickerPartitionStream
):
    """Stream for retrieving options contract snapshot data."""

    name = "options_contract_snapshot"
    primary_keys = ["ticker"]
    _use_cached_tickers_default = True

    schema = th.PropertiesList(
        th.Property("ticker", th.StringType),
        th.Property("break_even_price", th.NumberType),
        th.Property("fmv", th.NumberType),
        th.Property("fmv_last_updated", th.IntegerType),
        th.Property("implied_volatility", th.NumberType),
        th.Property("open_interest", th.NumberType),
        th.Property(
            "greeks",
            th.ObjectType(
                th.Property("delta", th.NumberType),
                th.Property("gamma", th.NumberType),
                th.Property("theta", th.NumberType),
                th.Property("vega", th.NumberType),
            ),
        ),
        th.Property(
            "last_quote",
            th.ObjectType(
                th.Property("ask", th.NumberType),
                th.Property("ask_size", th.NumberType),
                th.Property("bid", th.NumberType),
                th.Property("bid_size", th.NumberType),
                th.Property("ask_exchange", th.IntegerType),
                th.Property("bid_exchange", th.IntegerType),
                th.Property("last_updated", th.IntegerType),
                th.Property("midpoint", th.NumberType),
                th.Property("timeframe", th.StringType),
            ),
        ),
        th.Property(
            "last_trade",
            th.ObjectType(
                th.Property("price", th.NumberType),
                th.Property("size", th.IntegerType),
                th.Property("exchange", th.IntegerType),
                th.Property("sip_timestamp", th.IntegerType),
                th.Property("conditions", th.ArrayType(th.IntegerType)),
                th.Property("timeframe", th.StringType),
            ),
        ),
        th.Property(
            "day",
            th.ObjectType(
                th.Property("open", th.NumberType),
                th.Property("high", th.NumberType),
                th.Property("low", th.NumberType),
                th.Property("close", th.NumberType),
                th.Property("volume", th.NumberType),
                th.Property("vwap", th.NumberType),
                th.Property("change", th.NumberType),
                th.Property("change_percent", th.NumberType),
                th.Property("previous_close", th.NumberType),
                th.Property("last_updated", th.IntegerType),
            ),
        ),
        th.Property(
            "details",
            th.ObjectType(
                th.Property("contract_type", th.StringType),
                th.Property("exercise_style", th.StringType),
                th.Property("expiration_date", th.StringType),
                th.Property("shares_per_contract", th.NumberType),
                th.Property("strike_price", th.NumberType),
                th.Property("ticker", th.StringType),
            ),
        ),
        th.Property(
            "underlying_asset",
            th.ObjectType(
                th.Property("ticker", th.StringType),
                th.Property("price", th.NumberType),
                th.Property("change_to_break_even", th.NumberType),
                th.Property("last_updated", th.IntegerType),
                th.Property("timeframe", th.StringType),
                th.Property("value", th.NumberType),
            ),
        ),
    ).to_dict()

    def get_url(self, context: Context):
        path_params = context.get("path_params", {})
        underlying = path_params.get("underlying")
        option_contract = context.get(self._ticker_param)
        return f"{self.url_base}/v3/snapshot/options/{underlying}/{option_contract}"

    def get_records(
        self, context: dict[str, t.Any] | None
    ) -> t.Iterable[dict[str, t.Any]]:
        """Override to pass underlying through path_params for URL construction."""
        underlying = (context or {}).get("underlying")
        if not underlying:
            return

        contracts = self._tap.get_option_contracts_for_underlying(underlying)
        if not contracts:
            return

        _, base_query_params, base_path_params = self._prepare_context_and_params(
            dict(context)
        )

        for contract in contracts:
            contract_path_params = base_path_params.copy()
            contract_path_params["underlying"] = underlying
            contract_ctx: dict[str, t.Any] = {
                self._ticker_param: contract["ticker"],
                "underlying": underlying,
                "query_params": base_query_params.copy(),
                "path_params": contract_path_params,
            }
            yield from self.paginate_records(contract_ctx)

    def post_process(self, row, context: Context | None = None):
        row = super().post_process(row, context)
        if not row.get("ticker"):
            row["ticker"] = (row.get("details") or {}).get("ticker")
        return row


class OptionsBars1SecondStream(OptionsCustomBarsStream):
    name = "options_bars_1_second"


class OptionsBars30SecondStream(OptionsCustomBarsStream):
    name = "options_bars_30_second"


class OptionsBars1MinuteStream(OptionsCustomBarsStream):
    name = "options_bars_1_minute"


class OptionsBars5MinuteStream(OptionsCustomBarsStream):
    name = "options_bars_5_minute"


class OptionsBars30MinuteStream(OptionsCustomBarsStream):
    name = "options_bars_30_minute"


class OptionsBars1HourStream(OptionsCustomBarsStream):
    name = "options_bars_1_hour"


class OptionsBars1DayStream(OptionsCustomBarsStream):
    name = "options_bars_1_day"


class OptionsBars1WeekStream(OptionsCustomBarsStream):
    name = "options_bars_1_week"


class OptionsBars1MonthStream(OptionsCustomBarsStream):
    name = "options_bars_1_month"


class OptionsDailyTickerSummaryStream(
    OptionsTickerPartitionStream, BaseDailyTickerSummaryStream
):
    """Stream for retrieving options daily ticker summary."""

    name = "options_daily_ticker_summary"


class OptionsPreviousDayBarStream(
    OptionsTickerPartitionStream, BasePreviousDayBarSummaryStream
):
    """Stream for retrieving options previous day bar data."""

    name = "options_previous_day_bar"


class OptionsTradeStream(OptionsTickerPartitionStream, BaseTradeStream):
    """Stream for retrieving options trade data."""

    name = "options_trades"
    primary_keys = ["option_ticker", "exchange", "id"]

    schema = th.PropertiesList(
        th.Property("option_ticker", th.StringType),
        th.Property("underlying_ticker", th.StringType),
        th.Property("conditions", th.ArrayType(th.IntegerType)),
        th.Property("correction", th.IntegerType),
        th.Property("exchange", th.IntegerType),
        th.Property("participant_timestamp", th.IntegerType),
        th.Property("price", th.NumberType),
        th.Property("sip_timestamp", th.IntegerType),
        th.Property("size", th.NumberType),
    ).to_dict()

    def post_process(self, row, context: Context | None = None):
        row = super().post_process(row, context)
        allowed = {
            "option_ticker",
            "underlying_ticker",
            "conditions",
            "correction",
            "exchange",
            "participant_timestamp",
            "price",
            "sip_timestamp",
            "size",
        }
        return {k: row.get(k) for k in allowed if k in row}


class OptionsQuoteStream(OptionsTickerPartitionStream, BaseQuoteStream):
    """Stream for retrieving options quote data."""

    name = "options_quotes"
    primary_keys = ["option_ticker", "sip_timestamp", "sequence_number"]

    schema = th.PropertiesList(
        th.Property("option_ticker", th.StringType),
        th.Property("underlying_ticker", th.StringType),
        th.Property("ask_exchange", th.IntegerType),
        th.Property("ask_price", th.NumberType),
        th.Property("ask_size", th.NumberType),
        th.Property("bid_exchange", th.IntegerType),
        th.Property("bid_price", th.NumberType),
        th.Property("bid_size", th.NumberType),
        th.Property(
            "sequence_number",
            th.IntegerType(
                minimum=0,
                maximum=9_223_372_036_854_775_807,
            ),
        ),
        th.Property("sip_timestamp", th.IntegerType),
    ).to_dict()

    def post_process(self, row, context: Context | None = None):
        row = super().post_process(row, context)
        allowed = {
            "option_ticker",
            "underlying_ticker",
            "ask_exchange",
            "ask_price",
            "ask_size",
            "bid_exchange",
            "bid_price",
            "bid_size",
            "sequence_number",
            "sip_timestamp",
        }
        return {k: row.get(k) for k in allowed if k in row}


class OptionsUnusualTradesStream(_NanosecondIncrementalMixin, MassiveRestStream):
    """Unusual options trades across the US options tape (/options/v1/unusual-trades).

    Market-wide feed: filter via query_params (ticker, ticker.any_of, sip_timestamp
    ranges) rather than per-contract partitioning. PK mirrors options_quotes:
    sequence_number is unique per ticker within a session and resets daily, so
    sip_timestamp disambiguates across sessions.
    """

    name = "options_unusual_trades"
    primary_keys = ["ticker", "sip_timestamp", "sequence_number"]
    replication_key = "sip_timestamp"
    replication_method = "INCREMENTAL"
    is_timestamp_replication_key = True
    is_sorted = False

    _use_cached_tickers_default = False
    _api_expects_unix_timestamp = True
    _unix_timestamp_unit = "ns"

    schema = th.PropertiesList(
        th.Property("ticker", th.StringType),
        th.Property("underlying_ticker", th.StringType),
        th.Property("root", th.StringType),
        th.Property("conditions", th.ArrayType(th.IntegerType)),
        th.Property("exchange", th.IntegerType),
        th.Property("flags", th.ArrayType(th.StringType)),
        th.Property("price", th.NumberType),
        th.Property("sequence_number", th.IntegerType),
        th.Property("sip_timestamp", th.IntegerType),
        th.Property("size", th.IntegerType),
    ).to_dict()

    def get_url(self, context: Context = None) -> str:
        return f"{self.url_base}/options/v1/unusual-trades"


ADMIN_SEQUENCE_NUMBER_PROPERTY = th.Property(
    "sequence_number",
    th.IntegerType(
        minimum=0,
        maximum=9_223_372_036_854_775_807,
    ),
)


class _OptionsAdminFeedStream(_NanosecondIncrementalMixin, MassiveRestStream):
    """Base for market-wide streams derived from the OPRA administrative feed.

    Each record maps 1:1 to an OPRA admin message. ``id`` combines the SIP
    timestamp and sequence number of that message; PK mirrors options_trades.
    Subclasses set ``name``, ``schema`` and ``_url_path``.
    """

    primary_keys = ["exchange", "id"]
    replication_key = "timestamp"
    replication_method = "INCREMENTAL"
    is_timestamp_replication_key = True
    is_sorted = False

    _use_cached_tickers_default = False
    _api_expects_unix_timestamp = True
    _unix_timestamp_unit = "ns"
    _url_path: str

    def get_url(self, context: Context = None) -> str:
        return f"{self.url_base}{self._url_path}"


class OptionsAdminMessagesStream(_OptionsAdminFeedStream):
    """Raw OPRA admin messages, incl. FLEX trades (/options/v1/admin-messages).

    Market-wide feed: filter via query_params (exchange, timestamp ranges).
    """

    name = "options_admin_messages"
    _url_path = "/options/v1/admin-messages"

    schema = th.PropertiesList(
        th.Property("exchange", th.IntegerType),
        th.Property("id", th.StringType),
        th.Property("message", th.StringType),
        th.Property("retransmission", th.BooleanType),
        ADMIN_SEQUENCE_NUMBER_PROPERTY,
        th.Property("timestamp", th.IntegerType),
    ).to_dict()


class OptionsFlexTradesStream(_OptionsAdminFeedStream):
    """Parsed FLEX option trades from the OPRA admin feed (/options/v1/flex-trades).

    Market-wide feed: filter via query_params (underlying_ticker,
    underlying_ticker.any_of, timestamp ranges). Package headers, package legs,
    and after-close ADJ/ADJ% prints are separate records with distinct ``id``
    values; legs link to their header via ``package_id`` and ADJ prints link to
    the intraday print via ``adjusts_id``.
    """

    name = "options_flex_trades"
    _url_path = "/options/v1/flex-trades"

    schema = th.PropertiesList(
        th.Property("exchange", th.IntegerType),
        th.Property("id", th.StringType),
        th.Property("timestamp", th.IntegerType),
        ADMIN_SEQUENCE_NUMBER_PROPERTY,
        th.Property("date", th.DateType),
        th.Property("record_type", th.StringType),
        th.Property("message_type", th.StringType),
        th.Property("message", th.StringType),
        th.Property("retransmission", th.BooleanType),
        th.Property("package_id", th.StringType),
        th.Property("adjusts_id", th.StringType),
        th.Property("cancels_id", th.StringType),
        th.Property("leg_count", th.IntegerType),
        th.Property("leg_number", th.IntegerType),
        th.Property("standard_leg_count", th.IntegerType),
        th.Property("equity_leg_count", th.IntegerType),
        th.Property("underlying_ticker", th.StringType),
        th.Property("clearing_symbol", th.StringType),
        th.Property("contract_type", th.StringType),
        th.Property("exercise_style", th.StringType),
        th.Property("settlement", th.StringType),
        th.Property("expiration_date", th.DateType),
        th.Property("strike_price", th.NumberType),
        th.Property("dollar_strike_price", th.NumberType),
        th.Property("price", th.NumberType),
        th.Property("price_format", th.StringType),
        th.Property("price_type", th.StringType),
        th.Property("final_price", th.NumberType),
        th.Property("size", th.IntegerType),
        th.Property("delta", th.NumberType),
        th.Property("reference_price", th.NumberType),
        th.Property("closing_price", th.NumberType),
    ).to_dict()


class _OptionsDailyAnalyticsStream(MassiveRestStream):
    """Base for market-wide, end-of-day options analytics keyed by trading ``date``.

    Subclasses set ``name``, ``primary_keys``, ``schema`` and ``_url_path``.
    """

    replication_key = "date"
    replication_method = "INCREMENTAL"
    is_timestamp_replication_key = True
    # Rows are asked for in date order, so an interrupted backfill resumes.
    is_sorted = True

    _use_cached_tickers_default = False
    _incremental_timestamp_is_date = True
    _url_path: str
    # The API defaults to date.desc, which would bookmark the newest day first
    # and leave every earlier day unread.
    _required_sort = "date.asc"

    def __init__(self, tap):
        super().__init__(tap)
        fields = self.query_params.get("fields")
        if fields is not None:
            if not isinstance(fields, str):
                raise ConfigValidationError(
                    f"Stream {self.name} expects fields as a comma-separated string."
                )
            selected = [field.strip() for field in fields.split(",") if field.strip()]
            if selected:
                self.query_params["fields"] = ",".join(
                    dict.fromkeys([*selected, *self.primary_keys])
                )
            else:
                self.query_params.pop("fields")

    def _update_query_path_params_with_state(
        self,
        context: Context,
        query_params: dict,
        path_params: dict,
        pop_timestamp: bool = False,
    ) -> tuple[dict, dict]:
        if (
            pop_timestamp
            or self._cfg_starting_timestamp_key in ("date.gte", "date.gt")
            or self.other_params.get("loop_over_dates_gte_date")
        ):
            return super()._update_query_path_params_with_state(
                context, query_params, path_params, pop_timestamp=pop_timestamp
            )
        # A bookmark still constrains requests with no configured lower bound.
        if self._state_replication_value(context) or self.config.get("start_date"):
            start = self.get_starting_timestamp(context)
            if start is not None:
                query_params["date.gte"] = start.date().isoformat()
        return query_params, path_params

    def normalize_date_params(self, params: dict, force_date: bool = False) -> None:
        super().normalize_date_params(params, force_date)
        # Once the bookmark moves past the configured exclusion, replay that
        # day: the last checkpoint may fall between two strikes.
        if self._cfg_starting_timestamp_key == "date.gt" and "date.gt" in params:
            excluded = self.safe_parse_datetime(self._cfg_starting_timestamp_value)
            if params["date.gt"] > excluded.date().isoformat():
                params["date.gte"] = max(params.get("date.gte", ""), params["date.gt"])
                del params["date.gt"]

    def get_url(self, context: Context = None) -> str:
        return f"{self.url_base}{self._url_path}"


class OptionsOpenInterestByContractStream(_OptionsDailyAnalyticsStream):
    """Daily end-of-day open interest per options contract (/options/v1/open-interest).

    Market-wide feed: filter via query_params (ticker, root, contract_type,
    expiration_date, date ranges). One row per contract per trading day.
    """

    name = "options_open_interest_by_contract"
    primary_keys = ["ticker", "date"]
    _url_path = "/options/v1/open-interest"

    schema = th.PropertiesList(
        th.Property("ticker", th.StringType),
        th.Property("underlying_ticker", th.StringType),
        th.Property("root", th.StringType),
        th.Property("contract_type", th.StringType),
        th.Property("date", th.DateType),
        th.Property("expiration_date", th.DateType),
        th.Property("strike_price", th.NumberType),
        th.Property("open_interest", th.IntegerType),
    ).to_dict()


class OptionsOpenInterestByUnderlyingStream(_OptionsDailyAnalyticsStream):
    """Daily open interest rolled up per underlying (/options/v1/open-interest/underlying).

    Totals span every root on the underlying. One row per underlying per trading day.
    """

    name = "options_open_interest_by_underlying"
    primary_keys = ["underlying_ticker", "date"]
    _url_path = "/options/v1/open-interest/underlying"

    schema = th.PropertiesList(
        th.Property("underlying_ticker", th.StringType),
        th.Property("date", th.DateType),
        th.Property("open_interest", th.IntegerType),
        th.Property("open_interest_calls", th.IntegerType),
        th.Property("open_interest_puts", th.IntegerType),
    ).to_dict()


class OptionsGreeksStream(_OptionsDailyAnalyticsStream):
    """Daily end-of-day greeks and implied volatility (/options/v1/analytics).

    One row per listed contract per trading day; greeks/IV are null when the
    contract cannot be priced, with the solver inputs still populated.
    """

    name = "options_greeks"
    primary_keys = ["ticker", "date"]
    _url_path = "/options/v1/analytics"

    schema = th.PropertiesList(
        th.Property("ticker", th.StringType),
        th.Property("underlying_ticker", th.StringType),
        th.Property("root", th.StringType),
        th.Property("contract_type", th.StringType),
        th.Property("exercise_style", th.StringType),
        th.Property("date", th.DateType),
        th.Property("expiration_date", th.DateType),
        th.Property("strike_price", th.NumberType),
        th.Property("model", th.StringType),
        th.Property("delta", th.NumberType),
        th.Property("gamma", th.NumberType),
        th.Property("theta", th.NumberType),
        th.Property("vega", th.NumberType),
        th.Property("rho", th.NumberType),
        th.Property("implied_volatility", th.NumberType),
        th.Property("option_price", th.NumberType),
        th.Property("bid", th.NumberType),
        th.Property("ask", th.NumberType),
        th.Property("quote_timestamp", th.IntegerType),
        th.Property("underlying_price", th.NumberType),
        th.Property("underlying_timestamp", th.IntegerType),
        th.Property("dividend_yield", th.NumberType),
        th.Property("risk_free_rate", th.NumberType),
        th.Property("open_interest", th.IntegerType),
        th.Property("volume", th.IntegerType),
    ).to_dict()


# Shared by the /options/v1/analytics/{underlying,strike,expiration} Exposure endpoints.
# Only standard 100-share contracts count; exposure fields are null when no contract
# in the group has greeks.
OPTIONS_EXPOSURE_PROPERTIES = (
    th.Property("underlying_ticker", th.StringType),
    th.Property("date", th.DateType),
    th.Property("underlying_price", th.NumberType),
    th.Property("open_interest", th.IntegerType),
    th.Property("open_interest_calls", th.IntegerType),
    th.Property("open_interest_puts", th.IntegerType),
    th.Property("open_interest_with_greeks", th.IntegerType),
    th.Property("excluded_open_interest", th.IntegerType),
    th.Property("delta_exposure", th.NumberType),
    th.Property("gamma_exposure", th.NumberType),
    th.Property("gamma_exposure_calls", th.NumberType),
    th.Property("gamma_exposure_puts", th.NumberType),
)


class OptionsExposureByUnderlyingStream(_OptionsDailyAnalyticsStream):
    """Daily dealer exposure per underlying (/options/v1/analytics/underlying).

    Rolled up across every root and expiration. One row per underlying per trading day.
    """

    name = "options_exposure_by_underlying"
    primary_keys = ["underlying_ticker", "date"]
    _url_path = "/options/v1/analytics/underlying"

    schema = th.PropertiesList(
        *OPTIONS_EXPOSURE_PROPERTIES,
        th.Property("call_wall", th.NumberType),
        th.Property("put_wall", th.NumberType),
        th.Property("gamma_flip", th.NumberType),
        th.Property("put_call_ratio", th.NumberType),
    ).to_dict()


class OptionsExposureByStrikeStream(_OptionsDailyAnalyticsStream):
    """Daily dealer exposure per underlying and strike (/options/v1/analytics/strike).

    Summed across every expiration. One row per underlying, strike and trading day.
    """

    name = "options_exposure_by_strike"
    primary_keys = ["underlying_ticker", "date", "strike_price"]
    _url_path = "/options/v1/analytics/strike"

    schema = th.PropertiesList(
        *OPTIONS_EXPOSURE_PROPERTIES,
        th.Property("strike_price", th.NumberType),
    ).to_dict()


class OptionsExposureByExpirationStream(_OptionsDailyAnalyticsStream):
    """Daily dealer exposure and max pain per expiration (/options/v1/analytics/expiration).

    One row per underlying, expiration date and trading day.
    """

    name = "options_exposure_by_expiration"
    primary_keys = ["underlying_ticker", "date", "expiration_date"]
    _url_path = "/options/v1/analytics/expiration"

    schema = th.PropertiesList(
        *OPTIONS_EXPOSURE_PROPERTIES,
        th.Property("expiration_date", th.DateType),
        th.Property("max_pain", th.NumberType),
    ).to_dict()


class OptionsExchangesStream(BaseExchangesStream):
    """Options-specific exchanges."""

    name = "options_exchanges"
    _asset_class = "options"


class OptionsConditionCodesStream(BaseConditionCodesStream):
    """Options-specific condition codes."""

    name = "options_condition_codes"
    _asset_class = "options"


class OptionsSmaStream(OptionsTickerPartitionStream, BaseIndicatorStream):
    """Stream for retrieving options SMA indicator data."""

    name = "options_sma"
    indicator_type = "sma"


class OptionsEmaStream(OptionsTickerPartitionStream, BaseIndicatorStream):
    """Stream for retrieving options EMA indicator data."""

    name = "options_ema"
    indicator_type = "ema"


class OptionsMACDStream(OptionsTickerPartitionStream, BaseIndicatorStream):
    """Stream for retrieving options MACD indicator data."""

    name = "options_macd"
    indicator_type = "macd"
    schema = BaseIndicatorStream._build_schema(True)


class OptionsRSIStream(OptionsTickerPartitionStream, BaseIndicatorStream):
    """Stream for retrieving options RSI indicator data."""

    name = "options_rsi"
    indicator_type = "rsi"


class OptionsLastTradeStream(OptionsTickerPartitionStream, BaseLastTradeStream):
    """Stream for retrieving options last trade data."""

    name = "options_last_trade"


class OptionsChainSnapshotStream(
    _SnapshotNormalizationMixin, OptionalTickerPartitionStream
):
    """Stream for retrieving options chain snapshot data."""

    name = "options_chain_snapshot"
    primary_keys = ["ticker"]
    _ticker_param = "underlyingAsset"
    _use_cached_tickers_default = True
    _ticker_in_path_params = True
    ticker_selector_keys = ("option_tickers",)

    schema = th.PropertiesList(
        th.Property("ticker", th.StringType),
        th.Property("break_even_price", th.NumberType),
        th.Property("fmv", th.NumberType),
        th.Property("fmv_last_updated", th.IntegerType),
        th.Property("implied_volatility", th.NumberType),
        th.Property("open_interest", th.NumberType),
        th.Property(
            "greeks",
            th.ObjectType(
                th.Property("delta", th.NumberType),
                th.Property("gamma", th.NumberType),
                th.Property("theta", th.NumberType),
                th.Property("vega", th.NumberType),
            ),
        ),
        th.Property(
            "last_quote",
            th.ObjectType(
                th.Property("ask", th.NumberType),
                th.Property("ask_size", th.NumberType),
                th.Property("bid", th.NumberType),
                th.Property("bid_size", th.NumberType),
                th.Property("ask_exchange", th.IntegerType),
                th.Property("bid_exchange", th.IntegerType),
                th.Property("last_updated", th.IntegerType),
                th.Property("midpoint", th.NumberType),
                th.Property("timeframe", th.StringType),
            ),
        ),
        th.Property(
            "last_trade",
            th.ObjectType(
                th.Property("price", th.NumberType),
                th.Property("size", th.IntegerType),
                th.Property("exchange", th.IntegerType),
                th.Property("sip_timestamp", th.IntegerType),
                th.Property("conditions", th.ArrayType(th.IntegerType)),
                th.Property("timeframe", th.StringType),
            ),
        ),
        th.Property(
            "day",
            th.ObjectType(
                th.Property("open", th.NumberType),
                th.Property("high", th.NumberType),
                th.Property("low", th.NumberType),
                th.Property("close", th.NumberType),
                th.Property("volume", th.NumberType),
                th.Property("vwap", th.NumberType),
                th.Property("change", th.NumberType),
                th.Property("change_percent", th.NumberType),
                th.Property("previous_close", th.NumberType),
                th.Property("last_updated", th.IntegerType),
            ),
        ),
        th.Property(
            "details",
            th.ObjectType(
                th.Property("contract_type", th.StringType),
                th.Property("exercise_style", th.StringType),
                th.Property("expiration_date", th.StringType),
                th.Property("shares_per_contract", th.NumberType),
                th.Property("strike_price", th.NumberType),
                th.Property("ticker", th.StringType),
            ),
        ),
        th.Property(
            "underlying_asset",
            th.ObjectType(
                th.Property("ticker", th.StringType),
                th.Property("price", th.NumberType),
                th.Property("change_to_break_even", th.NumberType),
                th.Property("last_updated", th.IntegerType),
                th.Property("timeframe", th.StringType),
                th.Property("value", th.NumberType),
            ),
        ),
    ).to_dict()

    @property
    def partitions(self):
        selected_underlyings = self.get_ticker_list()
        if selected_underlyings is not None:
            return [{self._ticker_param: ticker} for ticker in selected_underlyings]
        return [
            {self._ticker_param: t["ticker"]}
            for t in self._tap.get_cached_stock_tickers()
        ]

    def get_url(self, context: Context = None) -> str:
        return f"{self.url_base}/v3/snapshot/options/{context.get('path_params').get(self._ticker_param)}"

    @staticmethod
    def _context_dedupe_key(context: t.Any) -> str:
        try:
            return json.dumps(context, sort_keys=True, default=str)
        except Exception:
            return repr(context)

    def _dedupe_duplicate_partition_entries(self) -> int:
        bookmarks = self.tap_state.get("bookmarks", {})
        stream_state = bookmarks.get(self.name)
        if not isinstance(stream_state, dict):
            return 0

        partitions = stream_state.get("partitions")
        if not isinstance(partitions, list) or len(partitions) < 2:
            return 0

        deduped_by_context: dict[str, dict] = {}
        for partition_state in partitions:
            if not isinstance(partition_state, dict):
                continue
            key = self._context_dedupe_key(partition_state.get("context"))
            deduped_by_context[key] = partition_state

        removed = len(partitions) - len(deduped_by_context)
        if removed > 0:
            stream_state["partitions"] = list(deduped_by_context.values())
        return removed

    def get_context_state(self, context: Context | None) -> dict:
        removed = self._dedupe_duplicate_partition_entries()
        if removed:
            logging.warning(
                "Removed %s duplicate options_chain_snapshot partition state entr%s before processing.",
                removed,
                "y" if removed == 1 else "ies",
            )
        try:
            return super().get_context_state(context)
        except ValueError as exc:
            if "duplicate entries for partition" not in str(exc):
                raise
            removed = self._dedupe_duplicate_partition_entries()
            if removed:
                logging.warning(
                    "Removed %s duplicate options_chain_snapshot partition state entr%s after lookup failure. Retrying.",
                    removed,
                    "y" if removed == 1 else "ies",
                )
                return super().get_context_state(context)
            raise

    def post_process(self, row, context: Context | None = None):
        row = super().post_process(row, context)
        if not row.get("ticker"):
            row["ticker"] = (row.get("details") or {}).get("ticker")
        return row


class OptionsUnifiedSnapshotStream(_SnapshotNormalizationMixin, MassiveRestStream):
    """Stream for retrieving options unified snapshot data.

    The Unified Snapshot endpoint retrieves consolidated market data across
    multiple asset classes in a single request. This is a bulk endpoint
    that returns multiple tickers at once with pagination.

    Configure via meltano.yml query_params:
    - type: "options" to filter to options only
    - ticker.gte: Starting ticker for lexicographic search (e.g., "O:" for all options)
    - limit: Results per page (max 250)
    """

    name = "options_unified_snapshot"
    primary_keys = ["ticker"]
    _use_cached_tickers_default = False

    schema = th.PropertiesList(
        th.Property("ticker", th.StringType),
        th.Property(
            "type", th.StringType
        ),  # enum: crypto, fx, indices, options, stocks
        th.Property("name", th.StringType),
        th.Property("market_status", th.StringType),
        th.Property("error", th.StringType),
        th.Property("message", th.StringType),
        th.Property("break_even_price", th.NumberType),
        th.Property("open_interest", th.NumberType),
        th.Property("fmv", th.NumberType),
        th.Property("fmv_last_updated", th.IntegerType),
        th.Property("implied_volatility", th.NumberType),
        th.Property("timeframe", th.StringType),
        th.Property("last_updated", th.IntegerType),
        th.Property(
            "last_minute",
            th.ObjectType(
                th.Property("close", th.NumberType),
                th.Property("high", th.NumberType),
                th.Property("low", th.NumberType),
                th.Property("open", th.NumberType),
                th.Property("transactions", th.IntegerType),
                th.Property("volume", th.NumberType),
                th.Property("vwap", th.NumberType),
            ),
        ),
        th.Property(
            "session",
            th.ObjectType(
                th.Property("change", th.NumberType),
                th.Property("change_percent", th.NumberType),
                th.Property("early_trading_change", th.NumberType),
                th.Property("early_trading_change_percent", th.NumberType),
                th.Property("open", th.NumberType),
                th.Property("high", th.NumberType),
                th.Property("low", th.NumberType),
                th.Property("close", th.NumberType),
                th.Property("late_trading_change", th.NumberType),
                th.Property("late_trading_change_percent", th.NumberType),
                th.Property("price", th.NumberType),
                th.Property("regular_trading_change", th.NumberType),
                th.Property("regular_trading_change_percent", th.NumberType),
                th.Property("volume", th.NumberType),
                th.Property("previous_close", th.NumberType),
            ),
        ),
        th.Property(
            "last_quote",
            th.ObjectType(
                th.Property("ask", th.NumberType),
                th.Property("ask_size", th.NumberType),
                th.Property("bid", th.NumberType),
                th.Property("bid_size", th.NumberType),
                th.Property("ask_exchange", th.IntegerType),
                th.Property("bid_exchange", th.IntegerType),
                th.Property("last_updated", th.IntegerType),
                th.Property("midpoint", th.NumberType),
                th.Property("timeframe", th.StringType),
            ),
        ),
        th.Property(
            "last_trade",
            th.ObjectType(
                th.Property("id", th.StringType),
                th.Property("price", th.NumberType),
                th.Property("size", th.IntegerType),
                th.Property("exchange", th.IntegerType),
                th.Property("sip_timestamp", th.IntegerType),
                th.Property("participant_timestamp", th.IntegerType),
                th.Property("last_updated", th.IntegerType),
                th.Property("conditions", th.ArrayType(th.IntegerType)),
                th.Property("timeframe", th.StringType),
            ),
        ),
        th.Property(
            "greeks",
            th.ObjectType(
                th.Property("delta", th.NumberType),
                th.Property("gamma", th.NumberType),
                th.Property("theta", th.NumberType),
                th.Property("vega", th.NumberType),
            ),
        ),
        th.Property(
            "details",
            th.ObjectType(
                th.Property("contract_type", th.StringType),
                th.Property("exercise_style", th.StringType),
                th.Property("expiration_date", th.StringType),
                th.Property("shares_per_contract", th.NumberType),
                th.Property("strike_price", th.NumberType),
            ),
        ),
        th.Property(
            "underlying_asset",
            th.ObjectType(
                th.Property("ticker", th.StringType),
                th.Property("price", th.NumberType),
                th.Property("change_to_break_even", th.NumberType),
                th.Property("last_updated", th.IntegerType),
                th.Property("timeframe", th.StringType),
                th.Property("value", th.NumberType),
            ),
        ),
    ).to_dict()

    def get_url(self, context: Context = None) -> str:
        return f"{self.url_base}/v3/snapshot"

    def post_process(self, row, context: Context | None = None):
        row = super().post_process(row, context)
        details = row.get("details")
        if isinstance(details, dict):
            details.pop("ticker", None)
        return row


# --- Quote Update Bars Streams ---


class BaseOptionsQuoteSnapshot(QuoteSnapshotStream):
    """Options quote update bars partitioned by underlying stock ticker.

    Partitions by underlying (~7K tickers), loops over contracts per
    underlying inside get_records with state reset per contract.
    """

    primary_keys = ["option_ticker", "asof_timestamp"]
    ticker_selector_keys = ("option_tickers",)
    schema = OPTIONS_QUOTE_SNAPSHOT_SCHEMA

    @property
    def partitions(self) -> list[dict]:
        """Build underlying-level partitions."""
        selected = self.resolve_select_tickers(selector_keys=self.ticker_selector_keys)
        underlyings = selected or [
            t["ticker"] for t in self._tap.get_cached_stock_tickers()
        ]
        return [{"underlying": u} for u in underlyings]

    def get_records(
        self, context: dict[str, t.Any] | None
    ) -> t.Iterable[dict[str, t.Any]]:
        """Fetch update bars for all contracts under an underlying."""
        underlying = (context or {}).get("underlying")
        if not underlying:
            return

        contracts = self._tap.get_option_contracts_for_underlying(underlying)
        if not contracts:
            return

        state = self.get_context_state(context)
        initial_bookmark = state.copy() if state else {}

        for contract in contracts:
            if state is not None:
                state.clear()
                state.update(initial_bookmark)

            contract_ctx = {**context, self._ticker_param: contract["ticker"]}
            yield from super().get_records(contract_ctx)

    def post_process(self, row, context=None):
        row = super().post_process(row, context)
        return _rename_to_option_ticker(row, context)


class OptionsQuoteSnapshot1SecondStream(
    BaseOptionsQuoteSnapshot, QuoteSnapshot1SecondStream
):
    name = "options_quote_snapshots_1_second"


class OptionsQuoteSnapshot30SecondStream(
    BaseOptionsQuoteSnapshot, QuoteSnapshot30SecondStream
):
    name = "options_quote_snapshots_30_second"


class OptionsQuoteSnapshot1MinuteStream(
    BaseOptionsQuoteSnapshot, QuoteSnapshot1MinuteStream
):
    name = "options_quote_snapshots_1_minute"


class OptionsQuoteSnapshot5MinuteStream(
    BaseOptionsQuoteSnapshot, QuoteSnapshot5MinuteStream
):
    name = "options_quote_snapshots_5_minute"


class OptionsQuoteSnapshot30MinuteStream(
    BaseOptionsQuoteSnapshot, QuoteSnapshot30MinuteStream
):
    name = "options_quote_snapshots_30_minute"


class OptionsQuoteSnapshot1HourStream(
    BaseOptionsQuoteSnapshot, QuoteSnapshot1HourStream
):
    name = "options_quote_snapshots_1_hour"
