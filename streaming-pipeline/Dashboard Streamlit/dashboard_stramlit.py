import streamlit as st
import pandas as pd
import plotly.graph_objects as go
import json
import os
import time

st.set_page_config(
    page_title="Patient Health Monitoring",
    page_icon="🏥",
    layout="wide"
)

st.markdown("""
<style>
    /* ── Page card container look ── */
    .block-container {
        padding-top: 0.3rem !important;
        padding-bottom: 0rem !important;
    }

    /* hide streamlit top padding */
    header[data-testid="stHeader"] { height: 0rem; }
    .stApp > header { display: none; }

    /* ── Vital cards ── */
    .vital-card {
        background: white;
        border: 1px solid #e5e7eb;
        border-radius: 10px;
        padding: 6px 10px;
        display: flex;
        align-items: center;
        gap: 8px;
        margin-bottom: 6px;
        height: 52px;
    }
    .vital-icon  { font-size: 18px; }
    .vital-value { font-size: 14px; font-weight: 700; color: #111827; margin: 0; }
    .vital-label { font-size: 11px; color: #6b7280; margin: 0; }

    /* ── Status badges ── */
    .status-badge {
        display: inline-block;
        padding: 2px 8px;
        border-radius: 999px;
        font-size: 11px;
        font-weight: 600;
    }
    .critical { background: #fee2e2; color: #dc2626; }
    .stable   { background: #dcfce7; color: #16a34a; }
    .warning  { background: #fef9c3; color: #ca8a04; }

    /* ── Alarm banner ── */
    .alarm-banner {
        background: #fff1f2;
        border: 1.5px solid #fca5a5;
        border-radius: 8px;
        padding: 5px 12px;
        display: flex;
        align-items: center;
        gap: 8px;
        margin-bottom: 6px;
        font-weight: 600;
        color: #dc2626;
        font-size: 12px;
    }
    .no-alarm-banner {
        background: #f0fdf4;
        border: 1.5px solid #86efac;
        border-radius: 8px;
        padding: 5px 12px;
        display: flex;
        align-items: center;
        gap: 8px;
        margin-bottom: 6px;
        font-weight: 600;
        color: #16a34a;
        font-size: 12px;
    }

    /* ── Gauge panel ── */
    .gauge-panel {
        background: white;
        border: 1px solid #e5e7eb;
        border-radius: 10px;
        padding: 6px 6px 2px 6px;
        height: 100%;
    }
    .gauge-title {
        text-align: center;
        font-weight: 700;
        font-size: 11px;
        color: #111827;
        margin-bottom: 2px;
    }
    .gauge-sub {
        text-align: center;
        font-size: 11px;
        color: #6b7280;
        margin-top: -4px;
    }

    .refresh-time { font-size: 12px; color: #9ca3af; margin-top: 4px; }

    div[data-testid="stMetric"] {
        background: white;
        border: 1px solid #e5e7eb;
        border-radius: 10px;
        padding: 8px 12px;
    }

    .chart-card {
        background: white;
        border: 1px solid #e5e7eb;
        border-radius: 10px;
        padding: 8px 12px;
    }
    .chart-title { font-weight: 700; font-size: 13px; color: #111827; margin-bottom: 1px; }
    .chart-sub   { font-size: 11px; color: #6b7280; margin-bottom: 2px; }

    /* reduce gap between streamlit elements */
    [data-testid="stVerticalBlock"] > [data-testid="stVerticalBlock"] {
        gap: 0rem !important;
    }
    div[data-testid="column"] { padding: 0 4px !important; }
</style>
""", unsafe_allow_html=True)


# ── Data loading ─────────────────────────────────────────────────────────
LIVE_JSON = "live_vitals.json"
FALLBACK_CSV = "VITL_new.csv"

@st.cache_data(ttl=5)
def load_data() -> pd.DataFrame:
    """Load from live JSON written by push_vitals.py; fall back to CSV."""
    if os.path.exists(LIVE_JSON):
        try:
            with open(LIVE_JSON) as f:
                raw: dict = json.load(f)   # {REFR_NO: [rows…]}
            rows = [r for records in raw.values() for r in records]
            df = pd.DataFrame(rows)
            df["REC_AT"] = pd.to_datetime(df["REC_AT"])
            return df
        except Exception:
            pass   # fall through to CSV

    # Fallback: original CSV
    df = pd.read_csv(FALLBACK_CSV, parse_dates=["REC_AT"])
    return df


def get_latest(df: pd.DataFrame, refr_no: int):
    sub = df[df["REFR_NO"] == refr_no]
    return None if sub.empty else sub.sort_values("REC_AT").iloc[-1]


def get_history(df: pd.DataFrame, refr_no: int, n: int = 30) -> pd.DataFrame:
    sub = df[df["REFR_NO"] == refr_no]
    return sub.sort_values("REC_AT").tail(n)


# ── Half-donut gauge helper (matches reference style) ────────────────────
def gauge_fig(value, min_val, max_val, thresholds, number_suffix=""):
    low, high = thresholds
    fig = go.Figure(go.Indicator(
        mode="gauge+number",
        value=value,
        number={"suffix": number_suffix, "font": {"size": 16}},
        gauge={
            "axis": {"range": [min_val, max_val], "tickwidth": 1, "tickcolor": "#9ca3af"},
            "bar":  {"color": "#374151", "thickness": 0.25},
            "bgcolor": "white",
            "borderwidth": 0,
            "steps": [
                {"range": [min_val, low],  "color": "#ef4444"},
                {"range": [low,  high],    "color": "#f5c518"},
                {"range": [high, max_val], "color": "#22c55e"},
            ],
        }
    ))
    fig.update_layout(height=150, margin=dict(t=5, b=0, l=10, r=10))
    return fig


# ── Vital card HTML ───────────────────────────────────────────────────────
def vital_card(icon, value, unit, label):
    return f"""
    <div class="vital-card">
        <div class="vital-icon">{icon}</div>
        <div>
            <p class="vital-value">{value} {unit}</p>
            <p class="vital-label">{label}</p>
        </div>
    </div>"""


# ── NEWS2 classification ──────────────────────────────────────────────────
def news2_status(score: int) -> tuple[str, str]:
    """Return (label, css_class) based on NEWS2 score."""
    if score >= 7:
        return "CRITICAL – High Risk", "critical"
    elif score >= 5:
        return "CRITICAL – Medium-High Risk", "critical"
    elif score >= 3:
        return "WARNING – Low-Medium Risk", "warning"
    else:
        return "STABLE – Low Risk", "stable"


# ── Layout ────────────────────────────────────────────────────────────────
df = load_data()
all_patients = sorted(df["REFR_NO"].unique())

col_title, col_refresh = st.columns([3, 1])
with col_title:
    st.markdown("#### 🏥 Patient Health Monitoring Dashboard")
with col_refresh:
    now = pd.Timestamp.now().strftime("%b %d, %Y %I:%M %p")
    source_label = "🔴 Live" if os.path.exists(LIVE_JSON) else "📁 CSV"
    st.markdown(
        f"<p class='refresh-time'>{source_label} &nbsp;|&nbsp; Data refreshed at {now}</p>",
        unsafe_allow_html=True
    )

# ── Alarm banner (full width, near the top like the reference) ───────────
row_for_banner = get_latest(df, all_patients[0]) if all_patients else None

# ───────────────────────────────────────────────────────────────────────
# Main row: left = patient selector + 8 vital cards (2x4 grid)
#           right = BP gauges + Pulse gauge
# ───────────────────────────────────────────────────────────────────────
left, right = st.columns([1.05, 2])

with left:
    selected = st.selectbox("Patient ID", all_patients, key="patient_select")
    row = get_latest(df, selected)

    if row is None:
        st.warning("No data for this patient.")
        st.stop()

    news2_score  = int(row["NEWS2"])
    alarm_active = int(row["ALARM"]) != 0
    status_label, status_cls = news2_status(news2_score)

    alarm_value = f"ALARM {int(row['ALARM'])}" if alarm_active else "None"
    alarm_icon  = "🚨" if alarm_active else "✅"

    # Row 1
    c1, c2 = st.columns(2)
    with c1:
        st.markdown(vital_card("🌡️", f"{row['TEMP_C']:.1f}", "°C", "Body Temperature"), unsafe_allow_html=True)
    with c2:
        st.markdown(vital_card("💓", f"{int(row['HR_BPM'])}", "bpm", "Heart Rate"), unsafe_allow_html=True)

    # Row 2
    c3, c4 = st.columns(2)
    with c3:
        st.markdown(vital_card("🫁", f"{int(row['RESP_RT'])}", "/min", "Respiratory Rate"), unsafe_allow_html=True)
    with c4:
        st.markdown(vital_card("💉", f"{int(row['ETCO2'])}", "mmHg", "EtCO₂"), unsafe_allow_html=True)

    # Row 3
    c5, c6 = st.columns(2)
    with c5:
        st.markdown(vital_card("🩸", f"{int(row['SPO2'])}", "%", "Oxygen Saturation"), unsafe_allow_html=True)
    with c6:
        st.markdown(vital_card("⚠️", f"{news2_score}", "", f"NEWS2 ({status_label.split('–')[0].strip()})"), unsafe_allow_html=True)

    # Row 4
    c7, c8 = st.columns(2)
    with c7:
        st.markdown(vital_card(alarm_icon, alarm_value, "", "Alarm Status"), unsafe_allow_html=True)
    with c8:
        st.markdown(vital_card("🛏️", f"{int(row['BED_ID'])}", "", f"Bed ID • Patient {int(row['PAT_ID'])}"), unsafe_allow_html=True)

with right:
    bp_ok = 90 <= row["BP_SYS"] <= 140 and 60 <= row["BP_DIA"] <= 90
    bp_label = "NORMAL" if bp_ok else "ABNORMAL"
    bp_cls   = "stable" if bp_ok else "critical"

    pulse_ok = 60 <= row["HR_BPM"] <= 100
    pulse_label = "NORMAL" if pulse_ok else "ABNORMAL"
    pulse_cls = "stable" if pulse_ok else "critical"

    # BP + Pulse header row above gauges
    bp_col, pulse_col = st.columns([2, 1])
    with bp_col:
        st.markdown(
            f"<div style='text-align:center;font-weight:700;font-size:12px;color:#111827;margin-bottom:2px;'>"
            f"Avg. Blood Pressure = {int(row['BP_SYS'])}/{int(row['BP_DIA'])} mmHg "
            f"&nbsp;<span class='status-badge {bp_cls}'>{bp_label}</span></div>",
            unsafe_allow_html=True
        )
    with pulse_col:
        st.markdown(
            f"<div style='text-align:center;font-weight:700;font-size:12px;color:#111827;margin-bottom:2px;'>"
            f"Pulse: &nbsp;<span class='status-badge {pulse_cls}'>{pulse_label}</span></div>",
            unsafe_allow_html=True
        )

    g1, g2, g3 = st.columns(3)

    with g1:
        st.markdown(
            f"<div class='gauge-panel'>"
            f"<div class='gauge-sub'>Systolic</div>",
            unsafe_allow_html=True
        )
        st.plotly_chart(gauge_fig(row["BP_SYS"], 40, 200, (90, 140), " mmHg"), use_container_width=True, key="g1")
        st.markdown("</div>", unsafe_allow_html=True)

    with g2:
        st.markdown(
            "<div class='gauge-panel'><div class='gauge-sub'>Diastolic</div>",
            unsafe_allow_html=True
        )
        st.plotly_chart(gauge_fig(row["BP_DIA"], 30, 130, (60, 90), " mmHg"), use_container_width=True, key="g2")
        st.markdown("</div>", unsafe_allow_html=True)

    with g3:
        st.markdown(
            f"<div class='gauge-panel'>"
            f"<div class='gauge-sub'>&nbsp;</div>",
            unsafe_allow_html=True
        )
        st.plotly_chart(gauge_fig(row["HR_BPM"], 0, 180, (60, 100), " bpm"), use_container_width=True, key="g3")
        st.markdown("</div>", unsafe_allow_html=True)

    # Alarm / status banner under the gauges, full width of the right column
    if alarm_active:
        st.markdown(
            f"<div class='alarm-banner'>🚨 ALARM ACTIVE &nbsp;|&nbsp; NEWS2 = {news2_score} "
            f"&nbsp;<span class='status-badge {status_cls}'>{status_label}</span></div>",
            unsafe_allow_html=True
        )
    else:
        st.markdown(
            f"<div class='no-alarm-banner'>✅ No Active Alarm &nbsp;|&nbsp; NEWS2 = {news2_score} "
            f"&nbsp;<span class='status-badge {status_cls}'>{status_label}</span></div>",
            unsafe_allow_html=True
        )

st.markdown("<div style='margin-top:3px'></div>", unsafe_allow_html=True)

# ── Trend charts ──────────────────────────────────────────────────────────
history = get_history(df, selected)

ch1, ch2 = st.columns(2)

# ── Chart 1: HR & SpO₂ dual-line ──────────────────────────────────────────
with ch1:
    st.markdown("<div class='chart-card'>", unsafe_allow_html=True)
    st.markdown(
        f"<p class='chart-title'>Heart Rate & SpO₂ Over Time</p>"
        f"<p class='chart-sub'>Patient {selected} — last {len(history)} readings</p>",
        unsafe_allow_html=True
    )

    fig = go.Figure()

    fig.add_trace(go.Scatter(
        x=history["REC_AT"],
        y=history["HR_BPM"],
        name="Heart Rate (bpm)",
        mode="lines+markers",
        line=dict(color="#60b4f0", width=2),
        marker=dict(size=5, color="#60b4f0"),
    ))

    fig.add_trace(go.Scatter(
        x=history["REC_AT"],
        y=history["SPO2"],
        name="SpO₂ (%)",
        mode="lines+markers",
        line=dict(color="#1e3a8a", width=2),
        marker=dict(size=5, color="#1e3a8a"),
    ))

    fig.update_layout(
        height=200,
        margin=dict(t=10, b=30, l=40, r=10),
        plot_bgcolor="#f9fafb",
        paper_bgcolor="white",
        legend=dict(
            orientation="h",
            y=1.18,
            x=0,
            font=dict(size=11),
            bgcolor="rgba(0,0,0,0)",
        ),
        xaxis=dict(
            title="Time",
            title_font=dict(size=11),
            tickformat="%I:%M %p",
            showgrid=True,
            gridcolor="#e5e7eb",
        ),
        yaxis=dict(
            title="HR (bpm) / SpO₂ (%)",
            title_font=dict(size=10),
            showgrid=True,
            gridcolor="#e5e7eb",
            range=[50, 110],
        ),
    )
    st.plotly_chart(fig, use_container_width=True)
    st.markdown("</div>", unsafe_allow_html=True)

# ── Chart 2: NEWS2 Early-Warning Score Trend (replaces step-count chart) ─
with ch2:
    st.markdown("<div class='chart-card'>", unsafe_allow_html=True)
    st.markdown(
        f"<p class='chart-title'>NEWS2 Early-Warning Score Trend</p>"
        f"<p class='chart-sub'>Patient {selected} — risk band & alarm events over time</p>",
        unsafe_allow_html=True
    )

    fig2 = go.Figure()

    x_min = history["REC_AT"].min()
    x_max = history["REC_AT"].max()

    # Risk-zone background bands: green (stable 0-2), yellow (warning 3-4), red (critical 5+)
    fig2.add_hrect(y0=0,  y1=2.999, fillcolor="#dcfce7", opacity=0.6, line_width=0)
    fig2.add_hrect(y0=3,  y1=4.999, fillcolor="#fef9c3", opacity=0.6, line_width=0)
    fig2.add_hrect(y0=5,  y1=9,     fillcolor="#fee2e2", opacity=0.6, line_width=0)

    # NEWS2 trend line
    fig2.add_trace(go.Scatter(
        x=history["REC_AT"],
        y=history["NEWS2"],
        name="NEWS2 Score",
        mode="lines+markers",
        line=dict(color="#374151", width=2),
        marker=dict(size=6, color="#374151"),
    ))

    # Highlight alarm events as red markers on top of the trend
    alarm_points = history[history["ALARM"] != 0]
    if not alarm_points.empty:
        fig2.add_trace(go.Scatter(
            x=alarm_points["REC_AT"],
            y=alarm_points["NEWS2"],
            name="Alarm Triggered",
            mode="markers",
            marker=dict(size=12, color="#dc2626", symbol="x", line=dict(width=2, color="#dc2626")),
        ))

    fig2.update_layout(
        height=200,
        margin=dict(t=10, b=30, l=40, r=10),
        plot_bgcolor="#f9fafb",
        paper_bgcolor="white",
        legend=dict(orientation="h", y=1.18, x=0, bgcolor="rgba(0,0,0,0)"),
        xaxis=dict(title="Time", tickformat="%I:%M %p", showgrid=True, gridcolor="#e5e7eb"),
        yaxis=dict(title="NEWS2 Score", range=[0, 9], dtick=1, showgrid=True, gridcolor="#e5e7eb"),
    )
    st.plotly_chart(fig2, use_container_width=True)
    st.markdown(
        "<p style='font-size:12px;color:#6b7280;margin-top:-6px'>"
        "🟩 Stable (0-2) &nbsp; 🟨 Warning (3-4) &nbsp; 🟥 Critical (5+) — "
        "❌ marks readings where the alarm fired."
        "</p>",
        unsafe_allow_html=True
    )
    st.markdown("</div>", unsafe_allow_html=True)

# ── Auto-refresh every 10 seconds ────────────────────────────────────────
time.sleep(3)
st.rerun()
