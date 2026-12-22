"""Benzinga stream type classes for tap-massive."""

from __future__ import annotations

from singer_sdk import typing as th
from singer_sdk.helpers.types import Context, Record

from tap_massive.client import MassiveRestStream, OptionalTickerPartitionStream
from tap_massive.utils import generate_surrogate_key

# --- FULL_TABLE Streams ---


class BenzingaAnalystDetailsStream(MassiveRestStream):
    """Benzinga Analyst Details Stream."""

    name = "benzinga_analyst_details"

    primary_keys = ["benzinga_id"]

    _use_cached_tickers_default = False

    schema = th.PropertiesList(
        th.Property("benzinga_id", th.StringType),
        th.Property("benzinga_firm_id", th.StringType),
        th.Property("firm_name", th.StringType),
        th.Property("full_name", th.StringType),
        th.Property("last_updated", th.DateTimeType),
        th.Property("overall_avg_return", th.NumberType),
        th.Property("overall_avg_return_percentile", th.NumberType),
        th.Property("overall_success_rate", th.NumberType),
        th.Property("smart_score", th.NumberType),
        th.Property("total_ratings", th.NumberType),
        th.Property("total_ratings_percentile", th.NumberType),
    ).to_dict()

    def get_url(self, context: Context = None):
        return f"{self.url_base}/benzinga/v1/analysts"


class BenzingaFirmDetailsStream(MassiveRestStream):
    """Benzinga Firm Details Stream."""

    name = "benzinga_firm_details"

    primary_keys = ["benzinga_id"]

    _use_cached_tickers_default = False

    schema = th.PropertiesList(
        th.Property("benzinga_id", th.StringType),
        th.Property("currency", th.StringType),
        th.Property("last_updated", th.DateTimeType),
        th.Property("name", th.StringType),
    ).to_dict()

    def get_url(self, context: Context = None):
        return f"{self.url_base}/benzinga/v1/firms"


class BenzingaConsensusRatingsStream(OptionalTickerPartitionStream):
    """Benzinga Consensus Ratings Stream (per-ticker aggregated ratings)."""

    name = "benzinga_consensus_ratings"

    primary_keys = ["ticker"]

    _use_cached_tickers_default = True
    _ticker_in_path_params = True

    schema = th.PropertiesList(
        th.Property("ticker", th.StringType),
        th.Property("buy_ratings", th.IntegerType),
        th.Property("consensus_price_target", th.NumberType),
        th.Property("consensus_rating", th.StringType),
        th.Property("consensus_rating_value", th.NumberType),
        th.Property("high_price_target", th.NumberType),
        th.Property("hold_ratings", th.IntegerType),
        th.Property("low_price_target", th.NumberType),
        th.Property("price_target_contributors", th.IntegerType),
        th.Property("ratings_contributors", th.IntegerType),
        th.Property("sell_ratings", th.IntegerType),
        th.Property("strong_buy_ratings", th.IntegerType),
        th.Property("strong_sell_ratings", th.IntegerType),
    ).to_dict()

    def get_url(self, context: Context = None):
        path_params = context.get("path_params", {})
        ticker = path_params.get(self._ticker_param)
        return f"{self.url_base}/benzinga/v1/consensus-ratings/{ticker}"

    def post_process(self, row: Record, context: Context | None = None) -> dict | None:
        row = super().post_process(row, context)
        if row is None:
            return None
        row["ticker"] = context.get(self._ticker_param)
        return row


# --- INCREMENTAL Streams (replication key: last_updated) ---


class BenzingaAnalystInsightsStream(MassiveRestStream):
    """Benzinga Analyst Insights Stream."""

    name = "benzinga_analyst_insights"

    primary_keys = ["benzinga_id"]
    replication_key = "last_updated"
    replication_method = "INCREMENTAL"
    is_timestamp_replication_key = True

    _use_cached_tickers_default = False

    schema = th.PropertiesList(
        th.Property("benzinga_id", th.StringType),
        th.Property("benzinga_firm_id", th.StringType),
        th.Property("benzinga_rating_id", th.StringType),
        th.Property("company_name", th.StringType),
        th.Property("date", th.DateType),
        th.Property("firm", th.StringType),
        th.Property("insight", th.StringType),
        th.Property("last_updated", th.DateTimeType),
        th.Property("price_target", th.NumberType),
        th.Property("rating", th.StringType),
        th.Property("rating_action", th.StringType),
        th.Property("ticker", th.StringType),
    ).to_dict()

    def get_url(self, context: Context = None):
        return f"{self.url_base}/benzinga/v1/analyst-insights"


class BenzingaAnalystRatingsStream(MassiveRestStream):
    """Benzinga Analyst Ratings Stream."""

    name = "benzinga_analyst_ratings"

    primary_keys = ["benzinga_id"]
    replication_key = "last_updated"
    replication_method = "INCREMENTAL"
    is_timestamp_replication_key = True

    _use_cached_tickers_default = False

    schema = th.PropertiesList(
        th.Property("adjusted_price_target", th.NumberType),
        th.Property("analyst", th.StringType),
        th.Property("benzinga_analyst_id", th.StringType),
        th.Property("benzinga_calendar_url", th.StringType),
        th.Property("benzinga_firm_id", th.StringType),
        th.Property("benzinga_id", th.StringType),
        th.Property("benzinga_news_url", th.StringType),
        th.Property("company_name", th.StringType),
        th.Property("currency", th.StringType),
        th.Property("date", th.DateType),
        th.Property("firm", th.StringType),
        th.Property("importance", th.IntegerType),
        th.Property("last_updated", th.DateTimeType),
        th.Property("notes", th.StringType),
        th.Property("previous_adjusted_price_target", th.NumberType),
        th.Property("previous_price_target", th.NumberType),
        th.Property("previous_rating", th.StringType),
        th.Property("price_percent_change", th.NumberType),
        th.Property("price_target", th.NumberType),
        th.Property("price_target_action", th.StringType),
        th.Property("rating", th.StringType),
        th.Property("rating_action", th.StringType),
        th.Property("ticker", th.StringType),
        th.Property("time", th.StringType),
    ).to_dict()

    def get_url(self, context: Context = None):
        return f"{self.url_base}/benzinga/v1/ratings"


class BenzingaBullsBearsSayStream(MassiveRestStream):
    """Benzinga Bulls Bears Say Stream."""

    name = "benzinga_bulls_bears_say"

    primary_keys = ["benzinga_id"]
    replication_key = "last_updated"
    replication_method = "INCREMENTAL"
    is_timestamp_replication_key = True

    _use_cached_tickers_default = False

    schema = th.PropertiesList(
        th.Property("bear_case", th.StringType),
        th.Property("benzinga_id", th.StringType),
        th.Property("bull_case", th.StringType),
        th.Property("last_updated", th.DateTimeType),
        th.Property("ticker", th.StringType),
    ).to_dict()

    def get_url(self, context: Context = None):
        return f"{self.url_base}/benzinga/v1/bulls-bears-say"


class BenzingaCorporateGuidanceStream(MassiveRestStream):
    """Benzinga Corporate Guidance Stream."""

    name = "benzinga_corporate_guidance"

    primary_keys = ["benzinga_id"]
    replication_key = "last_updated"
    replication_method = "INCREMENTAL"
    is_timestamp_replication_key = True

    _use_cached_tickers_default = False

    schema = th.PropertiesList(
        th.Property("benzinga_id", th.StringType),
        th.Property("company_name", th.StringType),
        th.Property("currency", th.StringType),
        th.Property("date", th.DateType),
        th.Property("eps_method", th.StringType),
        th.Property("estimated_eps_guidance", th.NumberType),
        th.Property("estimated_revenue_guidance", th.NumberType),
        th.Property("fiscal_period", th.StringType),
        th.Property("fiscal_year", th.IntegerType),
        th.Property("importance", th.IntegerType),
        th.Property("last_updated", th.DateTimeType),
        th.Property("max_eps_guidance", th.NumberType),
        th.Property("max_revenue_guidance", th.NumberType),
        th.Property("min_eps_guidance", th.NumberType),
        th.Property("min_revenue_guidance", th.NumberType),
        th.Property("notes", th.StringType),
        th.Property("positioning", th.StringType),
        th.Property("previous_max_eps_guidance", th.NumberType),
        th.Property("previous_max_revenue_guidance", th.NumberType),
        th.Property("previous_min_eps_guidance", th.NumberType),
        th.Property("previous_min_revenue_guidance", th.NumberType),
        th.Property("release_type", th.StringType),
        th.Property("revenue_method", th.StringType),
        th.Property("ticker", th.StringType),
        th.Property("time", th.StringType),
    ).to_dict()

    def get_url(self, context: Context = None):
        return f"{self.url_base}/benzinga/v1/guidance"


class BenzingaEarningsStream(MassiveRestStream):
    """Benzinga Earnings Stream."""

    name = "benzinga_earnings"

    primary_keys = ["benzinga_id", "ticker", "last_updated"]
    replication_key = "last_updated"
    replication_method = "INCREMENTAL"
    is_timestamp_replication_key = True

    _use_cached_tickers_default = False

    schema = th.PropertiesList(
        th.Property("actual_eps", th.NumberType),
        th.Property("actual_revenue", th.NumberType),
        th.Property("benzinga_id", th.StringType),
        th.Property("company_name", th.StringType),
        th.Property("currency", th.StringType),
        th.Property("date", th.DateType),
        th.Property("date_status", th.StringType),
        th.Property("eps_method", th.StringType),
        th.Property("eps_surprise", th.NumberType),
        th.Property("eps_surprise_percent", th.NumberType),
        th.Property("estimated_eps", th.NumberType),
        th.Property("estimated_revenue", th.NumberType),
        th.Property("fiscal_period", th.StringType),
        th.Property("fiscal_year", th.IntegerType),
        th.Property("importance", th.IntegerType),
        th.Property("last_updated", th.DateTimeType),
        th.Property("notes", th.StringType),
        th.Property("previous_eps", th.NumberType),
        th.Property("previous_revenue", th.NumberType),
        th.Property("revenue_method", th.StringType),
        th.Property("revenue_surprise", th.NumberType),
        th.Property("revenue_surprise_percent", th.NumberType),
        th.Property("ticker", th.StringType),
        th.Property("time", th.StringType),
    ).to_dict()

    def get_url(self, context: Context = None):
        return f"{self.url_base}/benzinga/v1/earnings"


# --- INCREMENTAL Stream (replication key: published) ---


class BenzingaNewsStream(MassiveRestStream):
    """Benzinga News Stream (v2 endpoint)."""

    name = "benzinga_news"

    primary_keys = ["benzinga_id"]
    replication_key = "published"
    replication_method = "INCREMENTAL"
    is_timestamp_replication_key = True

    _use_cached_tickers_default = False

    schema = th.PropertiesList(
        th.Property("author", th.StringType),
        th.Property("benzinga_id", th.IntegerType),
        th.Property("body", th.StringType),
        th.Property("channels", th.ArrayType(th.StringType)),
        th.Property("images", th.ArrayType(th.StringType)),
        th.Property("last_updated", th.DateTimeType),
        th.Property("published", th.DateTimeType),
        th.Property("tags", th.ArrayType(th.StringType)),
        th.Property("teaser", th.StringType),
        th.Property("tickers", th.ArrayType(th.StringType)),
        th.Property("title", th.StringType),
        th.Property("url", th.StringType),
    ).to_dict()

    def get_url(self, context: Context = None):
        return f"{self.url_base}/benzinga/v2/news"


# --- Earnings / Conference Call Streams (replication key: last_updated) ---

# Call metadata shared by the calls and transcripts endpoints.
_CALL_PROPERTIES = (
    th.Property("benzinga_call_id", th.StringType),
    th.Property("call_title", th.StringType),
    th.Property("company_name", th.StringType),
    th.Property("created", th.DateTimeType),
    th.Property("description", th.StringType),
    th.Property("duration", th.IntegerType),
    th.Property("end_time", th.DateTimeType),
    th.Property("exchange", th.StringType),
    th.Property("fiscal_period", th.StringType),
    th.Property("fiscal_year", th.IntegerType),
    th.Property("headline", th.StringType),
    th.Property("last_updated", th.DateTimeType),
    th.Property("start_time", th.DateTimeType),
    th.Property("status", th.StringType),
    th.Property("ticker", th.StringType),
    th.Property("webcast_url", th.StringType),
)


class BaseBenzingaCallStream(MassiveRestStream):
    """Base for Benzinga call/transcript streams, incremental on last_updated.

    last_updated is when Massive received a version of the row; a newer version
    (growing live transcript, final transcript, correction) gets a later value.
    """

    replication_key = "last_updated"
    replication_method = "INCREMENTAL"
    is_timestamp_replication_key = True
    # calls/transcripts can only be sorted by start_time, so rows arrive out of
    # last_updated order. Unsorted, the bookmark moves only when a sync completes and
    # never past the sync's start (the SDK signpost), so a row updated mid-sync is
    # read again by the next run.
    is_sorted = False

    _use_cached_tickers_default = False
    # The API rejects sort=last_updated here (HTTP 400): start_time is the only choice.
    _required_sort = "start_time.asc"
    # Earliest record per the docs: the last_updated.gte floor when config sets none.
    _history_start = "2024-07-23"

    endpoint = ""

    def parse_config_params(self) -> None:
        super().parse_config_params()
        # The client sends the bookmark only through a configured lower bound; with none,
        # every run would re-read everything. The start stays max(bookmark, floor,
        # start_date).
        query_params = self._normalize_cfg_param_keys(self.query_params)
        lower_bounds = {f"{self.replication_key}.gte", f"{self.replication_key}.gt"}
        if not lower_bounds & query_params.keys():
            query_params[f"{self.replication_key}.gte"] = self._history_start
        self.query_params = query_params

    def get_url(self, context: Context = None):
        return f"{self.url_base}/benzinga/v1/{self.endpoint}"


class BenzingaCallsStream(BaseBenzingaCallStream):
    """Benzinga Earnings and Conference Calls Stream (latest version per call)."""

    name = "benzinga_calls"
    endpoint = "calls"

    primary_keys = ["benzinga_call_id"]

    schema = th.PropertiesList(*_CALL_PROPERTIES).to_dict()


class BenzingaTranscriptsStream(BaseBenzingaCallStream):
    """Benzinga Earnings Call Transcripts Stream.

    Returns the latest transcript per call and transcription mode: when both live and
    non_live transcripts exist they are separate results. transcription_mode can be
    null (docs: live, non_live or null), so it is coerced to "" to keep the composite
    primary key non-null. Null-mode rows are kept, not filtered out, so no transcript
    is ever dropped; such a row keeps its own key when the same call later returns a
    live or non_live transcript.
    """

    name = "benzinga_transcripts"
    endpoint = "transcripts"

    primary_keys = ["benzinga_call_id", "transcription_mode"]

    schema = th.PropertiesList(
        *_CALL_PROPERTIES,
        th.Property("benzinga_transcript_id", th.StringType),
        th.Property("confidence_score", th.NumberType),
        th.Property("language", th.StringType),
        th.Property(
            "segments",
            th.ArrayType(
                th.ObjectType(
                    th.Property("confidence", th.NumberType),
                    # API returns millisecond offsets as strings (can be negative).
                    th.Property("end_time", th.StringType),
                    th.Property("segment_id", th.IntegerType),
                    th.Property("sentiment", th.NumberType),
                    th.Property("speaker", th.StringType),
                    th.Property("start_time", th.StringType),
                    th.Property("text", th.StringType),
                )
            ),
        ),
        th.Property("transcript_text", th.StringType),
        th.Property("transcription_mode", th.StringType),
    ).to_dict()

    def post_process(self, row: Record, context: Context | None = None) -> dict | None:
        row = super().post_process(row, context)
        if row is None:
            return None
        if row.get("transcription_mode") is None:
            row["transcription_mode"] = ""
        return row


class BenzingaLiveTranscriptsStream(BaseBenzingaCallStream):
    """Benzinga Live Earnings Call Transcripts Stream (one row per sentence).

    Rows are retained by the API for 48 hours after the call. Sentence rows (status
    in_progress) carry their position in the call (sequence); started and
    live_completed rows mark the call's start and end and carry no sentence, so
    sequence, and possibly benzinga_transcript_id (the id of the call's transcript),
    can be null on them. With more than one identity field nullable, and sequence an
    integer with no honest null stand-in, rows key on a surrogate over the identity
    fields. last_updated is left out, so a re-delivered sentence keeps its key.
    """

    name = "benzinga_live_transcripts"
    endpoint = "live-transcripts"
    # This endpoint only accepts sort=last_updated.
    _required_sort = "last_updated.asc"

    primary_keys = ["_surrogate_key"]

    _SURROGATE_KEY_FIELDS = (
        "benzinga_call_id",
        "benzinga_transcript_id",
        "status",
        "sequence",
    )

    schema = th.PropertiesList(
        th.Property("_surrogate_key", th.StringType),
        th.Property("benzinga_call_id", th.StringType),
        th.Property("benzinga_transcript_id", th.StringType),
        th.Property("call_start_time", th.DateTimeType),
        th.Property("call_title", th.StringType),
        th.Property("company_name", th.StringType),
        th.Property("confidence_score", th.NumberType),
        th.Property("created", th.DateTimeType),
        th.Property("cusip", th.StringType),
        th.Property("end_offset_ms", th.IntegerType),
        th.Property("exchange", th.StringType),
        th.Property("fiscal_period", th.StringType),
        th.Property("fiscal_year", th.IntegerType),
        th.Property("isin", th.StringType),
        th.Property("last_updated", th.DateTimeType),
        th.Property("sentence", th.StringType),
        th.Property("sequence", th.IntegerType),
        th.Property("speaker", th.StringType),
        th.Property("start_offset_ms", th.IntegerType),
        th.Property("status", th.StringType),
        th.Property("ticker", th.StringType),
        th.Property("transcription_mode", th.StringType),
        th.Property("webcast_url", th.StringType),
        th.Property(
            "words",
            th.ArrayType(
                th.ObjectType(
                    th.Property("confidence", th.NumberType),
                    th.Property("end", th.IntegerType),
                    th.Property("start", th.IntegerType),
                    th.Property("text", th.StringType),
                )
            ),
        ),
    ).to_dict()

    def post_process(self, row: Record, context: Context | None = None) -> dict | None:
        row = super().post_process(row, context)
        if row is None:
            return None
        identity = {f: row.get(f) for f in self._SURROGATE_KEY_FIELDS}
        row["_surrogate_key"] = generate_surrogate_key(identity)
        return row
