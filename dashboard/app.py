"""
Real-Time ML Feature Engineering Pipeline — Observability Dashboard
====================================================================
Provides:
  • Entity Viewer  — search any user_id or content_id for live features
  • Metrics Panel  — Feature Freshness, Late Events Dropped, Watermark Lag
  • Live Feed      — scrolling table of the most-recent feature updates
"""

import os
import time
from collections import defaultdict, deque
from datetime import datetime, timezone
from threading import Lock, Thread

import streamlit as st
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
from streamlit_autorefresh import st_autorefresh

# ── Configuration ─────────────────────────────────────────────────────────────
BOOTSTRAP = os.getenv("BOOTSTRAP_SERVERS", "kafka:29092")
FEATURE_TOPIC = os.getenv("FEATURE_STORE_TOPIC", "feature-store")
REFRESH_MS = int(os.getenv("DASHBOARD_REFRESH_MS", "2000"))
FEED_MAX = 200  # max rows kept in the live feed

# ── Shared state (updated by background Kafka thread) ────────────────────────
_lock = Lock()
_feature_store: dict[str, dict[str, dict]] = defaultdict(dict)
# { entity_id -> { feature_name -> { value, computed_at, received_at } } }

_live_feed: deque = deque(maxlen=FEED_MAX)
# Each item: { entity_id, feature_name, feature_value, computed_at, received_at }

_consumer_status = {"connected": False, "error": None, "messages_received": 0}


def _parse_iso(ts_str: str) -> datetime | None:
    """Parse an ISO-8601 timestamp string into a timezone-aware datetime."""
    if not ts_str:
        return None
    try:
        return datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
    except Exception:
        return None


def _consume_loop() -> None:
    """Background thread: continuously reads from feature-store topic."""
    while True:
        try:
            consumer = KafkaConsumer(
                FEATURE_TOPIC,
                bootstrap_servers=BOOTSTRAP,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                group_id="dashboard-consumer",
                value_deserializer=lambda b: __import__("json").loads(b.decode("utf-8")),
                consumer_timeout_ms=1000,
            )
            with _lock:
                _consumer_status["connected"] = True
                _consumer_status["error"] = None
        except NoBrokersAvailable as exc:
            with _lock:
                _consumer_status["connected"] = False
                _consumer_status["error"] = str(exc)
            time.sleep(5)
            continue

        try:
            while True:
                for msg in consumer:
                    payload = msg.value
                    if not isinstance(payload, dict):
                        continue
                    entity_id = str(payload.get("entity_id", ""))
                    feature_name = str(payload.get("feature_name", ""))
                    feature_value = payload.get("feature_value")
                    computed_at_str = payload.get("computed_at", "")
                    received_at = datetime.now(timezone.utc)

                    if not entity_id or not feature_name:
                        continue

                    row = {
                        "entity_id": entity_id,
                        "feature_name": feature_name,
                        "feature_value": feature_value,
                        "computed_at": _parse_iso(computed_at_str),
                        "received_at": received_at,
                    }
                    with _lock:
                        _feature_store[entity_id][feature_name] = row
                        _live_feed.appendleft(row)
                        _consumer_status["messages_received"] += 1
                time.sleep(0.1)
        except Exception as exc:
            with _lock:
                _consumer_status["connected"] = False
                _consumer_status["error"] = str(exc)
            time.sleep(3)


# Module-level flag so we only ever start ONE consumer thread per process,
# regardless of how many browser sessions open the dashboard.
_consumer_thread_started = False


def _start_consumer_if_needed() -> None:
    """Ensures the background Kafka consumer thread is running (process singleton)."""
    global _consumer_thread_started
    if not _consumer_thread_started:
        _consumer_thread_started = True
        t = Thread(target=_consume_loop, daemon=True)
        t.start()


def _freshness_str(dt: datetime | None) -> str:
    """Returns a human-readable staleness string."""
    if dt is None:
        return "—"
    delta = datetime.now(timezone.utc) - dt
    secs = int(delta.total_seconds())
    if secs < 0:
        return "just now"
    if secs < 60:
        return f"{secs}s ago"
    if secs < 3600:
        return f"{secs // 60}m {secs % 60}s ago"
    return f"{secs // 3600}h {(secs % 3600) // 60}m ago"


def _fmt_value(val) -> str:
    if isinstance(val, float):
        return f"{val:.4f}"
    return str(val) if val is not None else "—"


# ── Page config ────────────────────────────────────────────────────────────────
st.set_page_config(
    page_title="Feature Pipeline Dashboard",
    page_icon="⚡",
    layout="wide",
    initial_sidebar_state="collapsed",
)

# ── Inject custom CSS for a premium dark-mode look ────────────────────────────
st.markdown(
    """
    <style>
    @import url('https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700&display=swap');

    html, body, [class*="css"] {
        font-family: 'Inter', sans-serif;
    }
    .stApp {
        background: linear-gradient(135deg, #0d1117 0%, #161b22 50%, #0d1117 100%);
        color: #e6edf3;
    }

    /* ── Header banner ───────────────────────────────────────────── */
    .dashboard-header {
        background: linear-gradient(90deg, #1f6feb 0%, #388bfd 50%, #58a6ff 100%);
        border-radius: 12px;
        padding: 20px 28px;
        margin-bottom: 24px;
        box-shadow: 0 4px 24px rgba(31, 111, 235, 0.35);
    }
    .dashboard-header h1 {
        margin: 0;
        font-size: 1.8rem;
        font-weight: 700;
        color: #ffffff;
        letter-spacing: -0.5px;
    }
    .dashboard-header p {
        margin: 4px 0 0 0;
        font-size: 0.9rem;
        color: rgba(255,255,255,0.82);
    }

    /* ── Metric cards ────────────────────────────────────────────── */
    .metric-card {
        background: linear-gradient(135deg, #21262d 0%, #30363d 100%);
        border: 1px solid #30363d;
        border-radius: 12px;
        padding: 16px 20px;
        text-align: center;
        box-shadow: 0 2px 12px rgba(0,0,0,0.4);
        transition: transform 0.2s ease, box-shadow 0.2s ease;
    }
    .metric-card:hover {
        transform: translateY(-2px);
        box-shadow: 0 6px 20px rgba(0,0,0,0.5);
    }
    .metric-label {
        font-size: 0.72rem;
        font-weight: 600;
        color: #8b949e;
        text-transform: uppercase;
        letter-spacing: 0.8px;
        margin-bottom: 6px;
    }
    .metric-value {
        font-size: 1.6rem;
        font-weight: 700;
        color: #58a6ff;
        line-height: 1.1;
    }
    .metric-sub {
        font-size: 0.75rem;
        color: #6e7681;
        margin-top: 4px;
    }

    /* Coloured variants */
    .metric-value.green  { color: #3fb950; }
    .metric-value.orange { color: #f0883e; }
    .metric-value.red    { color: #f85149; }
    .metric-value.purple { color: #bc8cff; }

    /* ── Section headings ────────────────────────────────────────── */
    .section-header {
        font-size: 1rem;
        font-weight: 600;
        color: #c9d1d9;
        padding: 6px 0;
        border-bottom: 1px solid #30363d;
        margin-bottom: 14px;
        display: flex;
        align-items: center;
        gap: 8px;
    }

    /* ── Feature rows ────────────────────────────────────────────── */
    .feature-row {
        display: flex;
        justify-content: space-between;
        align-items: center;
        padding: 8px 14px;
        margin: 4px 0;
        background: #21262d;
        border-radius: 8px;
        border: 1px solid #30363d;
        transition: background 0.15s;
    }
    .feature-row:hover { background: #2d333b; }
    .feat-name {
        font-size: 0.82rem;
        color: #8b949e;
        font-family: 'Courier New', monospace;
    }
    .feat-value {
        font-size: 0.9rem;
        font-weight: 600;
        color: #e6edf3;
    }
    .feat-time {
        font-size: 0.72rem;
        color: #6e7681;
        margin-left: 12px;
        white-space: nowrap;
    }

    /* ── Connection status badge ─────────────────────────────────── */
    .status-dot {
        width: 9px; height: 9px;
        border-radius: 50%;
        display: inline-block;
        margin-right: 6px;
        animation: pulse 1.5s infinite;
    }
    .status-dot.connected    { background: #3fb950; }
    .status-dot.disconnected { background: #f85149; animation: none; }
    @keyframes pulse {
        0%, 100% { opacity: 1; }
        50%       { opacity: 0.4; }
    }

    /* ── Input styling ───────────────────────────────────────────── */
    .stTextInput > div > div > input {
        background: #21262d !important;
        color: #e6edf3 !important;
        border: 1px solid #30363d !important;
        border-radius: 8px !important;
    }

    /* Streamlit default table overrides */
    .stDataFrame { border-radius: 10px; overflow: hidden; }
    </style>
    """,
    unsafe_allow_html=True,
)

# ── Boot consumer thread ───────────────────────────────────────────────────────
_start_consumer_if_needed()

# ── Auto-refresh every REFRESH_MS ms ──────────────────────────────────────────
st_autorefresh(interval=REFRESH_MS, key="dashboard_refresh")

# ── Grab a consistent snapshot of shared state ────────────────────────────────
with _lock:
    feature_store_snap = {
        eid: dict(feats) for eid, feats in _feature_store.items()
    }
    feed_snap = list(_live_feed)
    status_snap = dict(_consumer_status)

now_utc = datetime.now(timezone.utc)

# ═══════════════════════════════════════════════════════════════════════════════
# HEADER
# ═══════════════════════════════════════════════════════════════════════════════
st.markdown(
    """
    <div class="dashboard-header">
      <h1>⚡ Real-Time Feature Pipeline</h1>
      <p>Live observability for the Kafka + Apache Flink ML Feature Engineering Pipeline</p>
    </div>
    """,
    unsafe_allow_html=True,
)

# ── Connection status row ──────────────────────────────────────────────────────
connected = status_snap["connected"]
dot_class = "connected" if connected else "disconnected"
status_text = "Connected to Kafka" if connected else f"Disconnected — {status_snap['error'] or 'retrying…'}"
total_msgs = status_snap["messages_received"]
distinct_entities = len(feature_store_snap)

st.markdown(
    f"""
    <p style="margin:0 0 18px 0; font-size:0.82rem; color:#8b949e;">
      <span class="status-dot {dot_class}"></span>{status_text} &nbsp;·&nbsp;
      {total_msgs:,} messages received &nbsp;·&nbsp;
      {distinct_entities} entities tracked &nbsp;·&nbsp;
      Last update: {now_utc.strftime('%H:%M:%S')} UTC
    </p>
    """,
    unsafe_allow_html=True,
)

# ═══════════════════════════════════════════════════════════════════════════════
# METRICS PANEL
# ═══════════════════════════════════════════════════════════════════════════════
st.markdown('<div class="section-header">📊 Pipeline Health Metrics</div>', unsafe_allow_html=True)

pipeline_feats = feature_store_snap.get("pipeline", {})

late_events_row = pipeline_feats.get("late_events_dropped", {})
watermark_lag_row = pipeline_feats.get("watermark_lag_ms", {})
late_events_val = late_events_row.get("feature_value", 0) or 0
watermark_lag_val = watermark_lag_row.get("feature_value", 0) or 0

# Feature freshness for click_rate and engagement_rate
# We scan all entities for the most recent entry of each feature name
click_rate_dt: datetime | None = None
engagement_rate_dt: datetime | None = None

for eid, feats in feature_store_snap.items():
    if eid == "pipeline":
        continue
    if "click_rate" in feats:
        rec_at = feats["click_rate"].get("received_at")
        if rec_at and (click_rate_dt is None or rec_at > click_rate_dt):
            click_rate_dt = rec_at
    if "engagement_rate" in feats:
        rec_at = feats["engagement_rate"].get("received_at")
        if rec_at and (engagement_rate_dt is None or rec_at > engagement_rate_dt):
            engagement_rate_dt = rec_at

freshness_cr = _freshness_str(click_rate_dt)
freshness_er = _freshness_str(engagement_rate_dt)

watermark_lag_s = int(watermark_lag_val / 1000) if watermark_lag_val else 0
wm_color = "green" if watermark_lag_s < 60 else ("orange" if watermark_lag_s < 300 else "red")
le_color = "green" if int(late_events_val) == 0 else ("orange" if int(late_events_val) < 10 else "red")

m1, m2, m3, m4, m5 = st.columns(5)

with m1:
    st.markdown(
        f"""<div class="metric-card">
          <div class="metric-label">🕐 click_rate Freshness</div>
          <div class="metric-value green">{freshness_cr}</div>
          <div class="metric-sub">per-user · 1-hr tumbling</div>
        </div>""",
        unsafe_allow_html=True,
    )

with m2:
    st.markdown(
        f"""<div class="metric-card">
          <div class="metric-label">🕐 engagement_rate Freshness</div>
          <div class="metric-value green">{freshness_er}</div>
          <div class="metric-sub">per-content · 15-min sliding</div>
        </div>""",
        unsafe_allow_html=True,
    )

with m3:
    st.markdown(
        f"""<div class="metric-card">
          <div class="metric-label">⚠️ Late Events Dropped</div>
          <div class="metric-value {le_color}">{int(late_events_val):,}</div>
          <div class="metric-sub">events before watermark</div>
        </div>""",
        unsafe_allow_html=True,
    )

with m4:
    st.markdown(
        f"""<div class="metric-card">
          <div class="metric-label">⏱ Watermark Lag</div>
          <div class="metric-value {wm_color}">{watermark_lag_s}s</div>
          <div class="metric-sub">wall-clock − latest watermark</div>
        </div>""",
        unsafe_allow_html=True,
    )

with m5:
    st.markdown(
        f"""<div class="metric-card">
          <div class="metric-label">📨 Total Messages</div>
          <div class="metric-value purple">{total_msgs:,}</div>
          <div class="metric-sub">from feature-store topic</div>
        </div>""",
        unsafe_allow_html=True,
    )

st.markdown("<br>", unsafe_allow_html=True)

# ═══════════════════════════════════════════════════════════════════════════════
# ENTITY VIEWER
# ═══════════════════════════════════════════════════════════════════════════════
st.markdown('<div class="section-header">🔍 Entity Feature Viewer</div>', unsafe_allow_html=True)

col_input, col_hint = st.columns([3, 5])
with col_input:
    query_id = st.text_input(
        "Enter user_id or content_id",
        placeholder="e.g. binge_0  or  content_0",
        key="entity_query",
        label_visibility="collapsed",
    )
with col_hint:
    st.markdown(
        "<p style='color:#6e7681;font-size:0.82rem;margin-top:8px;'>"
        "Type a user_id (e.g. <code>binge_0</code>, <code>news_2</code>, <code>user_5</code>) "
        "or content_id (e.g. <code>content_0</code>) to view its latest feature values.</p>",
        unsafe_allow_html=True,
    )

if query_id:
    entity_feats = feature_store_snap.get(query_id.strip(), {})
    if not entity_feats:
        st.warning(f"No features found for **{query_id}** yet. Features appear after the first window closes (simulated ~1 hour within minutes of real time). Keep waiting or try another entity.")
    else:
        st.markdown(
            f"<p style='font-size:0.82rem;color:#3fb950;margin:4px 0 12px 0;'>"
            f"✅ Found {len(entity_feats)} feature(s) for <strong>{query_id}</strong></p>",
            unsafe_allow_html=True,
        )
        feat_cols = st.columns(min(len(entity_feats), 3))
        for idx, (feat_name, feat_data) in enumerate(sorted(entity_feats.items())):
            col = feat_cols[idx % 3]
            val = feat_data.get("feature_value")
            comp_at = feat_data.get("computed_at")
            recv_at = feat_data.get("received_at")
            with col:
                st.markdown(
                    f"""<div class="feature-row" style="flex-direction:column;align-items:flex-start;gap:4px;">
                      <div class="feat-name">{feat_name}</div>
                      <div class="feat-value">{_fmt_value(val)}</div>
                      <div class="feat-time">
                        computed: {comp_at.strftime('%H:%M:%S UTC') if comp_at else '—'} &nbsp;|&nbsp;
                        received: {_freshness_str(recv_at)}
                      </div>
                    </div>""",
                    unsafe_allow_html=True,
                )

st.markdown("<br>", unsafe_allow_html=True)

# ═══════════════════════════════════════════════════════════════════════════════
# LIVE FEATURE FEED
# ═══════════════════════════════════════════════════════════════════════════════
st.markdown('<div class="section-header">📡 Live Feature Feed</div>', unsafe_allow_html=True)

non_pipeline_feed = [r for r in feed_snap if r["entity_id"] != "pipeline"][:50]

if not non_pipeline_feed:
    st.info("Waiting for features from the pipeline… Windows fire after enough simulated event time passes.")
else:
    import pandas as pd

    rows = []
    for r in non_pipeline_feed:
        rows.append({
            "Entity ID": r["entity_id"],
            "Feature Name": r["feature_name"],
            "Value": _fmt_value(r["feature_value"]),
            "Computed At": r["computed_at"].strftime("%H:%M:%S") if r["computed_at"] else "—",
            "Received": _freshness_str(r["received_at"]),
        })
    df = pd.DataFrame(rows)
    st.dataframe(
        df,
        use_container_width=True,
        hide_index=True,
    )

# ═══════════════════════════════════════════════════════════════════════════════
# PIPELINE INTERNALS
# ═══════════════════════════════════════════════════════════════════════════════
with st.expander("🔧 Pipeline Internal Metrics (Flink watermark & late-event tracking)"):
    if pipeline_feats:
        rows = []
        for feat_name, feat_data in sorted(pipeline_feats.items()):
            rows.append({
                "Metric": feat_name,
                "Value": _fmt_value(feat_data.get("feature_value")),
                "Last Updated": _freshness_str(feat_data.get("received_at")),
            })
        import pandas as pd
        st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)
    else:
        st.info("Pipeline metrics will appear once the Flink job is processing events.")

# ── Footer ─────────────────────────────────────────────────────────────────────
st.markdown(
    f"""
    <div style="margin-top:32px;padding-top:12px;border-top:1px solid #30363d;
                text-align:center;font-size:0.72rem;color:#6e7681;">
      Real-Time Feature Pipeline Dashboard &nbsp;·&nbsp;
      Kafka + Apache Flink &nbsp;·&nbsp;
      Auto-refreshing every {REFRESH_MS // 1000}s &nbsp;·&nbsp;
      {now_utc.strftime('%Y-%m-%d %H:%M:%S')} UTC
    </div>
    """,
    unsafe_allow_html=True,
)