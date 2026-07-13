import json
import os
import threading
from dataclasses import dataclass
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from kafka import KafkaProducer
from pyflink.common import Duration, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import OutputTag, RuntimeExecutionMode, StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource
from pyflink.datastream.functions import ProcessFunction, SinkFunction
from pyflink.table import EnvironmentSettings, StreamTableEnvironment
from pyflink.table.types import RowKind


BOOTSTRAP = os.getenv("BOOTSTRAP_SERVERS", "kafka:29092")
USER_TOPIC = os.getenv("USER_EVENTS_TOPIC", "user-events")
CONTENT_TOPIC = os.getenv("CONTENT_METADATA_TOPIC", "content-metadata")
FEATURE_TOPIC = os.getenv("FEATURE_STORE_TOPIC", "feature-store")
HEALTH_PORT = int(os.getenv("FLINK_HEALTH_PORT", "8089"))


def to_iso(timestamp: datetime) -> str:
    return timestamp.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def parse_timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def event_time_millis(value: str) -> int:
    return int(parse_timestamp(value).timestamp() * 1000)


class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):  # noqa: N802
        if self.path == "/health":
            body = b"ok"
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        self.send_response(404)
        self.end_headers()

    def log_message(self, format, *args):  # noqa: A003
        return


def start_health_server() -> None:
    server = ThreadingHTTPServer(("0.0.0.0", HEALTH_PORT), HealthHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()


@dataclass
class EventRecord:
    user_id: str
    content_id: str
    event_type: str
    dwell_time_ms: int
    timestamp: datetime


@dataclass
class FeatureRecord:
    entity_id: str
    feature_name: str
    feature_value: object
    computed_at: datetime


class KafkaFeatureSink(SinkFunction):
    def __init__(self, topic: str):
        self.topic = topic
        self.producer = None

    def open(self, runtime_context):
        self.producer = KafkaProducer(
            bootstrap_servers=BOOTSTRAP,
            value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            key_serializer=lambda key: key.encode("utf-8") if key is not None else None,
            acks="all",
            linger_ms=10,
        )

    def invoke(self, value, context):
        # value is either a FeatureRecord (from side-output metrics)
        # or a Row from the changelog stream (positional fields: 0=entity_id,
        # 1=feature_name, 2=feature_value, 3=computed_at, 4=feature_key).
        if isinstance(value, FeatureRecord):
            payload = {
                "entity_id": value.entity_id,
                "feature_name": value.feature_name,
                "feature_value": value.feature_value,
                "computed_at": to_iso(value.computed_at),
            }
            feature_key = f"{value.entity_id}:{value.feature_name}"
        else:
            # Row from changelog stream: filter retraction rows (-D, -U)
            row_kind = value.get_row_kind()
            if row_kind not in (RowKind.INSERT, RowKind.UPDATE_AFTER):
                return

            # Positional access is the reliable way to read PyFlink Row fields
            entity_id = str(value[0])
            feature_name = str(value[1])
            feature_value = value[2]
            computed_at_raw = value[3]  # LocalDateTime from SQL window_end

            # Convert LocalDateTime / datetime / str to ISO-8601 string
            if hasattr(computed_at_raw, "strftime"):
                computed_at_str = computed_at_raw.strftime("%Y-%m-%dT%H:%M:%S") + "Z"
            elif isinstance(computed_at_raw, str):
                computed_at_str = computed_at_raw
            else:
                computed_at_str = to_iso(datetime.now(timezone.utc))

            payload = {
                "entity_id": entity_id,
                "feature_name": feature_name,
                "feature_value": feature_value,
                "computed_at": computed_at_str,
            }
            feature_key = f"{entity_id}:{feature_name}"

        self.producer.send(self.topic, key=feature_key, value=payload)

    def close(self):
        if self.producer is not None:
            self.producer.flush()
            self.producer.close()


class LateEventMetricsProcessFunction(ProcessFunction):
    """
    Tracks per-event watermark lag and counts late events.
    Late events (timestamp < current watermark) are counted and sent to the
    side output as a metric; they are NOT yielded downstream so they do not
    pollute the windowed computations.
    """

    def __init__(self, metric_tag: OutputTag):
        self.metric_tag = metric_tag
        self.late_event_count = 0
        self._last_watermark_lag_emit_ms = 0

    def process_element(self, value, ctx):
        payload = json.loads(value)
        current_watermark = ctx.timer_service().current_watermark()
        now = datetime.now(timezone.utc)
        now_ms = int(now.timestamp() * 1000)

        # ── Watermark lag metric ─────────────────────────────────────────────
        if current_watermark < 0:
            watermark_lag_ms = 0
        else:
            watermark_lag_ms = max(0, now_ms - current_watermark)

        # Emit watermark lag at most once per second to avoid flooding
        if now_ms - self._last_watermark_lag_emit_ms >= 1000:
            self._last_watermark_lag_emit_ms = now_ms
            ctx.output(
                self.metric_tag,
                FeatureRecord(
                    entity_id="pipeline",
                    feature_name="watermark_lag_ms",
                    feature_value=float(watermark_lag_ms),
                    computed_at=now,
                ),
            )

        # ── Late event detection ─────────────────────────────────────────────
        event_ts_ms = event_time_millis(payload["timestamp"])
        is_late = current_watermark >= 0 and event_ts_ms < current_watermark

        if is_late:
            self.late_event_count += 1
            print(
                f"[LATE EVENT] user={payload['user_id']} event_ts={payload['timestamp']} "
                f"watermark_ms={current_watermark} late_count={self.late_event_count}",
                flush=True,
            )
            ctx.output(
                self.metric_tag,
                FeatureRecord(
                    entity_id="pipeline",
                    feature_name="late_events_dropped",
                    feature_value=float(self.late_event_count),
                    computed_at=now,
                ),
            )
            # Late events are dropped (not yielded); watermark has passed
            return

        yield EventRecord(
            user_id=payload["user_id"],
            content_id=payload["content_id"],
            event_type=payload["event_type"],
            dwell_time_ms=int(payload["dwell_time_ms"]),
            timestamp=parse_timestamp(payload["timestamp"]),
        )


def create_user_event_source(env: StreamExecutionEnvironment):
    """
    Creates a Kafka source for user-events with a 30-second bounded
    out-of-orderness watermark strategy, as required by the spec.
    """
    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(BOOTSTRAP)
        .set_topics(USER_TOPIC)
        .set_group_id("flink-late-event-observer")
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    watermark_strategy = (
        WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(30))
        .with_timestamp_assigner(
            lambda value, _: event_time_millis(json.loads(value)["timestamp"])
        )
    )

    return env.from_source(source, watermark_strategy, "user-events-source")


def register_tables(t_env: StreamTableEnvironment) -> None:
    """
    Registers Flink SQL tables for user_events and content_metadata,
    both backed by Kafka topics.
    """
    t_env.execute_sql(
        f"""
        CREATE TABLE user_events (
          user_id STRING,
          content_id STRING,
          event_type STRING,
          dwell_time_ms INT,
          `timestamp` TIMESTAMP_LTZ(3),
          WATERMARK FOR `timestamp` AS `timestamp` - INTERVAL '30' SECOND,
          proc_time AS PROCTIME()
        ) WITH (
          'connector' = 'kafka',
          'topic' = '{USER_TOPIC}',
          'properties.bootstrap.servers' = '{BOOTSTRAP}',
          'properties.group.id' = 'flink-feature-engineering',
          'scan.startup.mode' = 'earliest-offset',
          'format' = 'json',
          'json.ignore-parse-errors' = 'true'
        )
        """
    )

    t_env.execute_sql(
        f"""
        CREATE TABLE content_metadata (
          content_id STRING,
          category STRING,
          creator_id STRING,
          publish_timestamp TIMESTAMP_LTZ(3),
          proc_time AS PROCTIME(),
          PRIMARY KEY (content_id) NOT ENFORCED
        ) WITH (
          'connector' = 'kafka',
          'topic' = '{CONTENT_TOPIC}',
          'properties.bootstrap.servers' = '{BOOTSTRAP}',
          'properties.group.id' = 'flink-content-metadata',
          'scan.startup.mode' = 'earliest-offset',
          'format' = 'json',
          'json.ignore-parse-errors' = 'true'
        )
        """
    )


def build_feature_queries(t_env: StreamTableEnvironment):
    """
    Builds the four feature computation queries:
      1. click_rate         — per-user, 1-hour tumbling window
      2. avg_dwell_time     — per-user, 1-hour tumbling window
      3. engagement_rate    — per-content, 15-min sliding / 5-min slide
      4. category_affinity  — per-user, stream-table join + 1-hour tumbling window
    """
    # ── 1. Per-user click_rate (tumbling 1 h) ────────────────────────────────
    user_click_rate = t_env.sql_query(
        """
        SELECT
          user_id AS entity_id,
          'click_rate' AS feature_name,
          CAST(
            CASE
              WHEN COUNT(*) = 0 THEN 0.0
              ELSE SUM(CASE WHEN event_type = 'click' THEN 1 ELSE 0 END) * 1.0 / COUNT(*)
            END AS DOUBLE
          ) AS feature_value,
          window_end AS computed_at,
          CONCAT(user_id, ':', 'click_rate') AS feature_key
        FROM TABLE(
          TUMBLE(TABLE user_events, DESCRIPTOR(`timestamp`), INTERVAL '1' HOUR)
        )
        GROUP BY user_id, window_start, window_end
        """
    )

    # ── 2. Per-user avg_dwell_time (tumbling 1 h) ────────────────────────────
    user_avg_dwell = t_env.sql_query(
        """
        SELECT
          user_id AS entity_id,
          'avg_dwell_time' AS feature_name,
          CAST(AVG(CAST(dwell_time_ms AS DOUBLE)) AS DOUBLE) AS feature_value,
          window_end AS computed_at,
          CONCAT(user_id, ':', 'avg_dwell_time') AS feature_key
        FROM TABLE(
          TUMBLE(TABLE user_events, DESCRIPTOR(`timestamp`), INTERVAL '1' HOUR)
        )
        GROUP BY user_id, window_start, window_end
        """
    )

    # ── 3. Per-content engagement_rate (sliding 15 min / slide 5 min) ────────
    content_engagement = t_env.sql_query(
        """
        SELECT
          content_id AS entity_id,
          'engagement_rate' AS feature_name,
          CAST(
            CASE
              WHEN SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END) = 0 THEN 0.0
              ELSE (
                SUM(CASE WHEN event_type IN ('like', 'share') THEN 1 ELSE 0 END) * 1.0 /
                SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END)
              )
            END AS DOUBLE
          ) AS feature_value,
          window_end AS computed_at,
          CONCAT(content_id, ':', 'engagement_rate') AS feature_key
        FROM TABLE(
          HOP(TABLE user_events, DESCRIPTOR(`timestamp`), INTERVAL '5' MINUTE, INTERVAL '15' MINUTE)
        )
        GROUP BY content_id, window_start, window_end
        """
    )

    # ── 4. category_affinity_score (stream-table join + tumbling 1 h) ────────
    # First enrich events with content category via a temporal join
    t_env.create_temporary_view(
        "enriched_events",
        t_env.sql_query(
            """
            SELECT
              e.user_id,
              e.content_id,
              e.event_type,
              e.dwell_time_ms,
              e.`timestamp`,
              COALESCE(m.category, 'unknown') AS category
            FROM user_events AS e
            LEFT JOIN content_metadata FOR SYSTEM_TIME AS OF e.proc_time AS m
            ON e.content_id = m.content_id
            """
        ),
    )

    category_affinity = t_env.sql_query(
        """
        SELECT
          user_id AS entity_id,
          CONCAT('category_affinity_score_', category) AS feature_name,
          CAST(COUNT(*) AS DOUBLE) AS feature_value,
          window_end AS computed_at,
          CONCAT(user_id, ':', CONCAT('category_affinity_score_', category)) AS feature_key
        FROM TABLE(
          TUMBLE(TABLE enriched_events, DESCRIPTOR(`timestamp`), INTERVAL '1' HOUR)
        )
        GROUP BY user_id, category, window_start, window_end
        """
    )

    return (
        user_click_rate
        .union_all(user_avg_dwell)
        .union_all(content_engagement)
        .union_all(category_affinity)
    )


def main() -> None:
    start_health_server()
    print("[Flink Job] Health server started on port", HEALTH_PORT, flush=True)

    # ── Streaming environment ─────────────────────────────────────────────────
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    env.set_parallelism(1)

    t_env = StreamTableEnvironment.create(
        env, environment_settings=EnvironmentSettings.in_streaming_mode()
    )
    register_tables(t_env)
    print("[Flink Job] Tables registered", flush=True)

    # ── Side-output tag for pipeline metrics ──────────────────────────────────
    metric_tag = OutputTag("pipeline-metrics")

    # ── Late-event tracking on the raw event stream ───────────────────────────
    raw_events = create_user_event_source(env)
    tracked_events = raw_events.process(LateEventMetricsProcessFunction(metric_tag))
    tracked_metrics = tracked_events.get_side_output(metric_tag)

    # Write pipeline metrics (watermark lag, late events) to feature store
    tracked_metrics.add_sink(KafkaFeatureSink(FEATURE_TOPIC))

    # ── Feature computations via Flink Table/SQL API ──────────────────────────
    feature_table = build_feature_queries(t_env)

    # Convert to changelog stream; KafkaFeatureSink will filter retraction rows
    feature_stream = t_env.to_changelog_stream(feature_table)
    feature_stream.add_sink(KafkaFeatureSink(FEATURE_TOPIC))

    print("[Flink Job] Submitting job: Real-Time Feature Pipeline", flush=True)
    env.execute("Real-Time Feature Pipeline")


if __name__ == "__main__":
    main()