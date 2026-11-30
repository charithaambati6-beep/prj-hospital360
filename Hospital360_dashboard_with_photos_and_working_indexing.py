import base64
import html
import os
import re
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

import altair as alt
import numpy as np
import pandas as pd
import psycopg2
import streamlit as st
from pymongo import MongoClient

try:  # write the dark theme next to the app once, so tables and widgets are dark too (applies on next restart)
    _cfg = os.path.join(".streamlit", "config.toml")
    if not os.path.exists(_cfg):
        os.makedirs(".streamlit", exist_ok=True)
        with open(_cfg, "w", encoding="utf-8") as _f:
            _f.write('[theme]\nbase = "dark"\nprimaryColor = "#26d9d2"\nbackgroundColor = "#07101c"\n'
                     'secondaryBackgroundColor = "#101e30"\ntextColor = "#edf6ff"\n')
except Exception:
    pass

st.set_page_config(page_title="HOSPITAL360 | Enterprise Command", page_icon="✚",
                   layout="wide", initial_sidebar_state="expanded")

# ------------------------- CONNECTION SETTINGS (edit here only) -------------------------
PG_MAIN = dict(host="localhost", port=5432, dbname="Hospital360", user="postgres", password="charitha")
PG_REPLICAS = [("Replica 1", 5433, "hospital360_sub1"), ("Replica 2", 5434, "hospital360_sub2")]
PG_REPLICA_PASSWORD = "Replica@2026"
MONGO_URI = "mongodb://localhost:27017/"
MONGOS_URI = "mongodb://localhost:27018/"
MONGO_SHARDS = [("SHARD 1 · RS1", 27101), ("SHARD 2 · RS2", 27201)]
SHARDED_DB = "HOSPITAL_360"  # database that lives on the sharded cluster (through mongos)
# Docker members are named like mongo-rs1-1:27017, which this PC cannot resolve. The dashboard finds the
# published local ports by scanning these ranges and matching each node to its replica set by name.
LOCAL_PORT_RANGES = [range(27017, 27051), range(27100, 27131), range(27200, 27231), range(27300, 27331)]

PALETTE = ["#26d9d2", "#ffc36b", "#5595ff", "#ff7185", "#40d6a0", "#b18cff", "#ff9f68", "#69c8ff"]

# ------------------------- VISUAL SYSTEM -------------------------
st.markdown("""
<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800;900&display=swap');
:root{--bg:#07101c;--p:#101e30;--p2:#14263b;--line:#29415b;--txt:#edf6ff;--muted:#91a8c2;--cyan:#26d9d2;--blue:#5595ff;--green:#40d6a0;--gold:#ffc36b;--red:#ff7185}
html,body,[class*="css"]{font-family:Inter,sans-serif}
.stApp{background:radial-gradient(ellipse at 50% -20%,#1c3b57 0,#0a1727 42%,#060c15 100%);color:var(--txt)}
[data-testid="stHeader"]{background:#07101cdd}
.block-container{max-width:100%!important;padding:4rem 1.15rem 1rem!important;margin-top:0!important}
[data-testid="stAppViewContainer"],[data-testid="stMain"]{overflow-x:hidden}
@media (max-width:900px){.block-container{padding:4rem .7rem 1rem!important}.hero{flex-direction:column;align-items:flex-start;gap:10px}}
[data-testid="stSidebar"]{background:linear-gradient(180deg,#0c1b2d,#08111e);border-right:1px solid #29415b;min-width:245px}
[data-testid="stSidebar"] *{color:#dcecff}
.brand{font-size:29px;font-weight:900;letter-spacing:-1.5px;color:#fff;padding:8px 5px 0}
.brand span{color:var(--cyan)}
.brandsub{font-size:9px;letter-spacing:3px;color:#7894b1;padding:0 7px 20px}
.eyebrow{font-size:9px;letter-spacing:2px;color:#7190ad;font-weight:900;margin:17px 5px 7px}
div[role=radiogroup]{gap:4px}
div[role=radiogroup] label{border:1px solid transparent;border-radius:9px;padding:7px 9px}
div[role=radiogroup] label:hover{background:#172d45;border-color:#2b4b69}
div[role=radiogroup] label[data-checked=true]{background:linear-gradient(90deg,#10404c,#172d49);border-color:#258c91}
div[role=radiogroup] label p{font-size:12px;font-weight:700}
.hero{display:flex;justify-content:space-between;align-items:center;padding:16px 20px;border:1px solid #2b4a67;border-radius:15px;background:linear-gradient(105deg,#142c44,#102136 60%,#12394a);box-shadow:0 12px 35px #0005;margin-bottom:12px}
.herotitle{font-size:23px;font-weight:900;letter-spacing:-.7px;color:#f3f8ff}
.herosub{font-size:9px;letter-spacing:1.3px;color:#9bb5cf;margin-top:5px}
.live{border:1px solid #277963;background:#10372f;color:#67e7b5;padding:7px 11px;border-radius:30px;font-size:9px;font-weight:900;letter-spacing:1px}
.section{display:flex;justify-content:space-between;align-items:center;margin:13px 2px 8px}
.section b{font-size:11px;letter-spacing:1.7px;color:#e5f2ff}
.section span{font-size:9px;letter-spacing:1px;color:#7793af}
.card{background:linear-gradient(145deg,#14263b,#0d1929);border:1px solid #2a425d;border-radius:12px;padding:13px 14px;margin-bottom:9px;box-shadow:0 7px 20px #0003;min-height:100px}
.klabel{font-size:9px;color:#91aac4;font-weight:900;letter-spacing:1.2px}
.kvalue{font-size:27px;color:#f4f8ff;font-weight:900;line-height:1.25;margin-top:9px}
.kfoot{font-size:9px;color:#7f9bb7;margin-top:5px}
.panel{background:linear-gradient(145deg,#112238,#0c1726);border:1px solid #2a425d;border-radius:12px;padding:13px 14px;margin-bottom:10px;box-shadow:0 8px 22px #0002}
.ptitle{font-size:11px;font-weight:900;letter-spacing:1px;color:#eaf4ff;margin:6px 0 4px}
.psub{font-size:9px;color:#819bb6;margin-bottom:10px}
.row{display:flex;justify-content:space-between;gap:10px;padding:8px 0;border-bottom:1px solid #233950;font-size:10px;color:#b9cce0}
.row:last-child{border:0}
.ok{color:#61e5b1;font-weight:900}.warn{color:#ffca78;font-weight:900}.bad{color:#ff8292;font-weight:900}
div[data-testid=stDataFrame]{border:1px solid #29415b;border-radius:10px;overflow:hidden}
.stTextInput input,.stSelectbox div[data-baseweb=select]{background:#102137;color:#eff7ff;border-color:#2b4561}
.stButton button{width:100%;background:linear-gradient(90deg,#087f88,#1b65a7);color:white;border:0;border-radius:8px;font-weight:800}
[data-testid=stMetric]{background:#13263c;border:1px solid #2b4561;border-radius:10px;padding:10px}
[data-testid=stMetricLabel]{color:#9cb4cd}
[data-testid=stMetricValue]{color:#f3f8ff}
.h360-photo-mosaic{display:grid;grid-template-columns:repeat(12,minmax(0,1fr));grid-auto-rows:86px;gap:12px;margin:8px 0 20px}
.h360-photo{position:relative;grid-row:span var(--photo-rows);min-height:170px;overflow:hidden;border-radius:17px;border:1px solid #41627d;background:#102238;box-shadow:0 12px 28px #0005;isolation:isolate}
.h360-photo img{display:block;width:100%;height:100%;min-height:100%;object-fit:cover;position:absolute;inset:0;transition:transform .55s ease,filter .55s ease;filter:saturate(1.12) contrast(1.04)}
.h360-photo:hover img{transform:scale(1.055);filter:saturate(1.25) contrast(1.06)}
.h360-photo-shade{position:absolute;inset:35% 0 0;background:linear-gradient(180deg,transparent 0%,#061321dd 100%);z-index:1}
.h360-photo-label{position:absolute;z-index:2;left:14px;bottom:13px;color:#fff;font-size:12px;font-weight:800;letter-spacing:.3px;text-shadow:0 2px 8px #000}
.h360-photo.feature{grid-column:span 7;grid-row:span 3;min-height:275px}
.h360-photo.tall{grid-column:span 5;grid-row:span 3;min-height:275px}
.h360-photo.wide{grid-column:span 4;grid-row:span 2;min-height:175px}
.h360-photo.compact{grid-column:span 4;grid-row:span 2;min-height:175px}
@media(max-width:850px){.h360-photo-mosaic{grid-template-columns:repeat(6,minmax(0,1fr));grid-auto-rows:70px;gap:8px}.h360-photo.feature,.h360-photo.tall{grid-column:span 6;grid-row:span 2;min-height:190px}.h360-photo.wide,.h360-photo.compact{grid-column:span 3;grid-row:span 2;min-height:140px}}
@media(max-width:520px){.h360-photo.wide,.h360-photo.compact{grid-column:span 6}}
hr{border-color:#263e57}
[data-testid=stAlert] p,[data-testid=stAlert] li,[data-testid=stAlert] code{color:#eaf3ff!important}
.pcard{background:linear-gradient(145deg,#14263b,#0d1929);border:1px solid #2a425d;border-radius:14px;padding:14px 16px;margin-bottom:6px;min-height:225px;box-shadow:0 7px 20px #0003}
.pname{font-size:16px;font-weight:900;color:#f4f8ff}
.pid{font-size:10px;color:#7f9bb7;letter-spacing:1px;margin-bottom:6px}
.pmeta{display:flex;gap:14px;flex-wrap:wrap;font-size:10px;color:#91aac4;margin:7px 0}
.pmeta b{color:#eaf4ff;font-size:12px;margin-left:3px}
.plabel{font-size:9px;font-weight:900;letter-spacing:1.4px;color:#7190ad;margin:9px 0 4px}
.chip{display:inline-block;padding:3px 9px;border-radius:20px;font-size:11px;font-weight:700;margin:0 5px 4px 0}
.chip.c1{background:#10404c;border:1px solid #258c91;color:#7cf0e9}
.chip.c2{background:#3a2d12;border:1px solid #8a6a2a;color:#ffd592}
.pgrid{display:grid;grid-template-columns:repeat(auto-fill,minmax(300px,1fr));gap:12px}
.pgrid .pcard{margin-bottom:0}
.insight{border-left:4px solid #36d6a0;border-radius:10px;background:#0f2034;padding:11px 14px;margin:8px 0}
.insight.warn{border-color:#ffc36b}.insight.bad{border-color:#ff7185}
.ititle{font-weight:800;font-size:13px;color:#f1f7ff}
.idetail{font-size:11px;color:#9bb3cc;margin-top:3px;font-weight:400}
footer,#MainMenu{visibility:hidden}
.replica-card{background:linear-gradient(145deg,#14263b,#0b1928);border:1px solid #2c5268;border-radius:18px;padding:22px 23px;box-shadow:0 10px 28px #0005;margin-bottom:12px}
.replica-card.healthy{border:2px solid #36d6a0;box-shadow:0 0 18px #20c98b25}
.replica-head{display:flex;justify-content:space-between;align-items:center}
.replica-name{font-size:23px;font-weight:900;color:#f2f7ff}
.replica-sub{font-size:11px;color:#91a8c2;margin-top:3px}
.replica-badge{background:#103b31;border:1px solid #32b985;color:#62e6b1;padding:7px 13px;border-radius:24px;font-size:11px;font-weight:900}
.replica-badge.off{background:#3b1a22;border-color:#b94b5c;color:#ff8292}
.replica-metric{display:flex;justify-content:space-between;align-items:center;padding:12px 0 7px;border-bottom:1px solid #29415b;color:#b9cce0;font-size:13px}
.replica-metric strong{color:#65e7b4;font-size:17px}
</style>
""", unsafe_allow_html=True)


# ------------------------- GENERIC HELPERS -------------------------
def norm(s):
    return re.sub(r"[^a-z0-9]", "", str(s).lower())


def choose_name(names, aliases):
    by_norm = {norm(x): x for x in names}
    for alias in aliases:
        if norm(alias) in by_norm:
            return by_norm[norm(alias)]
    for alias in aliases:
        target = norm(alias)
        for key, original in by_norm.items():
            if target in key or key in target:
                return original
    return None


def pretty(k):
    return str(k).replace("_", " ").title()


def fmt_value(v):
    """Turn nested dict / list values (e.g. medicines) into readable text, never raw JSON."""
    if isinstance(v, dict):
        return " · ".join(f"{pretty(k)}: {fmt_value(x)}" for k, x in v.items())
    if isinstance(v, (list, tuple, set)):
        return "  |  ".join(str(fmt_value(x)) for x in v)
    if v is None:
        return "—"
    return v


def hidden_field(k):
    n = norm(k)
    return ("image" in n or "allerg" in n or "phone" in n or "mobile" in n or "contactnumber" in n or n == "contact")


def readable_records(records):
    clean = []
    for record in records:
        row = {}
        for key, val in record.items():
            if hidden_field(key):
                continue
            if any(token in norm(key) for token in ("medicine", "medication", "drug")) and has_placeholder_medicine(val):
                continue
            if isinstance(val, (list, tuple)) and val and all(isinstance(x, dict) for x in val):
                for sk in dict.fromkeys(k for x in val for k in x):
                    row[f"{pretty(key)} {pretty(sk)}"] = ", ".join(
                        str(fmt_value(x.get(sk))) for x in val if x.get(sk) not in (None, ""))
            elif isinstance(val, dict):
                for sub_k, sub_v in val.items():
                    row[f"{pretty(key)} {pretty(sub_k)}"] = fmt_value(sub_v)
            else:
                row[pretty(key)] = fmt_value(val)
        clean.append(row)
    return clean


def show_df(df, height=None):
    df = df.copy()
    for c in df.columns:
        if df[c].dtype == object:
            df[c] = df[c].fillna("—").astype(str)
    kwargs = dict(hide_index=True)
    if height:
        kwargs["height"] = height
    try:
        st.dataframe(df, width="stretch", **kwargs)
    except TypeError:
        st.dataframe(df, use_container_width=True, **kwargs)


def show_chart(chart):
    try:
        st.altair_chart(chart, width="stretch", theme=None)
    except TypeError:
        st.altair_chart(chart, use_container_width=True, theme=None)


def style_chart(chart, height):
    return (chart.properties(height=height)
            .configure(background="transparent")
            .configure_view(strokeWidth=0)
            .configure_axis(labelColor="#a9bfd6", titleColor="#a9bfd6", gridColor="#233950",
                            domainColor="#2b4561", tickColor="#2b4561", labelFontSize=11)
            .configure_legend(labelColor="#dcecff", titleColor="#91a8c2", orient="bottom"))


def visual_banner(kind, title, subtitle):
    'Small offline SVG illustration; no external image host or extra package required.'
    art = {
        "hospital": '''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 520 170"><defs><linearGradient id="g" x2="1" y2="1"><stop stop-color="#1b5368"/><stop offset="1" stop-color="#10263d"/></linearGradient></defs><rect width="520" height="170" rx="20" fill="url(#g)"/><rect x="54" y="38" width="168" height="112" rx="9" fill="#e9f5ff"/><rect x="78" y="18" width="120" height="28" rx="7" fill="#26d9d2"/><path d="M128 23h20v18h-20zM119 32h38v9h-38z" fill="#0b3544"/><g fill="#8fb8cf"><rect x="73" y="58" width="27" height="25" rx="3"/><rect x="111" y="58" width="27" height="25" rx="3"/><rect x="151" y="58" width="27" height="25" rx="3"/><rect x="73" y="96" width="27" height="25" rx="3"/><rect x="151" y="96" width="27" height="25" rx="3"/></g><rect x="111" y="96" width="27" height="54" rx="3" fill="#26d9d2"/><path d="M290 115c0-29 24-53 53-53s53 24 53 53" fill="none" stroke="#ffc36b" stroke-width="10" stroke-linecap="round"/><circle cx="343" cy="52" r="24" fill="#ffc36b"/><path d="M408 50h62M408 73h47M408 96h58" stroke="#d9e9f7" stroke-width="7" stroke-linecap="round" opacity=".85"/></svg>''',
        "patient": '''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 520 170"><defs><linearGradient id="g" x2="1" y2="1"><stop stop-color="#21466b"/><stop offset="1" stop-color="#10263d"/></linearGradient></defs><rect width="520" height="170" rx="20" fill="url(#g)"/><circle cx="125" cy="66" r="34" fill="#ffc36b"/><path d="M62 151c5-42 28-62 63-62s58 20 63 62" fill="#26d9d2"/><rect x="220" y="28" width="226" height="115" rx="12" fill="#eaf5ff"/><rect x="244" y="49" width="90" height="10" rx="5" fill="#2b647d"/><rect x="244" y="72" width="174" height="7" rx="4" fill="#9ab7c9"/><rect x="244" y="91" width="150" height="7" rx="4" fill="#9ab7c9"/><rect x="244" y="110" width="112" height="7" rx="4" fill="#9ab7c9"/><circle cx="405" cy="54" r="20" fill="#40d6a0"/><path d="M395 54l7 7 13-15" fill="none" stroke="#0b3544" stroke-width="5" stroke-linecap="round" stroke-linejoin="round"/></svg>''',
        "billing": '''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 520 170"><defs><linearGradient id="g" x2="1" y2="1"><stop stop-color="#4b3a20"/><stop offset="1" stop-color="#152a40"/></linearGradient></defs><rect width="520" height="170" rx="20" fill="url(#g)"/><path d="M95 22h150v126l-15-9-15 9-15-9-15 9-15-9-15 9-15-9-15 9z" fill="#fff3dc"/><path d="M121 49h97M121 69h75M121 89h88" stroke="#b5a17e" stroke-width="7" stroke-linecap="round"/><rect x="121" y="109" width="54" height="18" rx="5" fill="#26a88e"/><rect x="294" y="39" width="145" height="91" rx="13" fill="#e9f5ff"/><rect x="294" y="58" width="145" height="23" fill="#26d9d2"/><path d="M315 101h51M315 115h91" stroke="#7191a8" stroke-width="7" stroke-linecap="round"/><circle cx="413" cy="101" r="13" fill="#ffc36b"/></svg>'''
    }
    svg = art.get(kind)
    if not svg:
        return
    encoded = base64.b64encode(svg.encode("utf-8")).decode("ascii")
    st.markdown(
        f'<div style="display:flex;align-items:center;gap:18px;padding:10px 12px;margin:6px 0 14px;'
        f'border:1px solid #29415b;border-radius:16px;background:#0d1b2b;">'
        f'<img alt="{html.escape(title)}" src="data:image/svg+xml;base64,{encoded}" '
        f'style="width:220px;max-width:38%;height:auto;border-radius:12px;">'
        f'<div><div style="font-size:18px;font-weight:900;color:#edf6ff">{html.escape(title)}</div>'
        f'<div style="font-size:11px;color:#91a8c2;margin-top:5px">{html.escape(subtitle)}</div></div></div>',
        unsafe_allow_html=True)


# Real-world illustrative healthcare photography. These are reference photos, not Hospital360 facility photos
# and not images of any patient stored in the connected database.
HOSPITAL_PHOTOS = {
    # Distinct, high-resolution healthcare photographs; each key has its own image.
    "consultation": "https://images.unsplash.com/photo-1576091160399-112ba8d25d1d?auto=format&fit=crop&w=1500&q=88",
    "ward": "https://images.unsplash.com/photo-1519494026892-80bbd2d6fd0d?auto=format&fit=crop&w=1500&q=88",
    "ct": "https://images.unsplash.com/photo-1511174511562-5f7f18b874f8?auto=format&fit=crop&w=1500&q=88",
    "bedside": "https://images.unsplash.com/photo-1584515933487-779824d29309?auto=format&fit=crop&w=1500&q=88",
    "diagnostics": "https://images.unsplash.com/photo-1579154204601-01588f351e67?auto=format&fit=crop&w=1500&q=88",
    "team": "https://images.unsplash.com/photo-1612349317150-e413f6a5b16d?auto=format&fit=crop&w=1500&q=88",
    "corridor": "https://images.unsplash.com/photo-1538108149393-fbbd81895907?auto=format&fit=crop&w=1500&q=88",
    "outpatient": "https://images.unsplash.com/photo-1584982751601-97dcc096659c?auto=format&fit=crop&w=1500&q=88",
    "nurse": "https://images.unsplash.com/photo-1581056771107-24ca5f033842?auto=format&fit=crop&w=1500&q=88",
    "lab": "https://images.unsplash.com/photo-1551076805-e1869033e561?auto=format&fit=crop&w=1500&q=88",
    "radiology": "https://images.unsplash.com/photo-1559757175-0eb30cd8c063?auto=format&fit=crop&w=1500&q=88",
    "doctor_portrait": "https://images.unsplash.com/photo-1582750433449-648ed127bb54?auto=format&fit=crop&w=1500&q=88",
    "patient_room": "https://images.unsplash.com/photo-1586773860418-d37222d8fce3?auto=format&fit=crop&w=1500&q=88",
    "medical_team": "https://images.unsplash.com/photo-1579684385127-1ef15d508118?auto=format&fit=crop&w=1500&q=88",
    "medical_scan": "https://images.unsplash.com/photo-1583911860205-72f8ac8ddcbe?auto=format&fit=crop&w=1500&q=88",
    "reception": "https://images.unsplash.com/photo-1629909613654-28e377c37b09?auto=format&fit=crop&w=1500&q=88",
}
CLINICAL_REFERENCE_PHOTOS = [
    ("Chest X-ray reference", HOSPITAL_PHOTOS["radiology"]),
    ("Radiology / MRI reference", HOSPITAL_PHOTOS["medical_scan"]),
]

def photo_gallery(title, items, columns=3, height=205, note=None):
    """Editorial, asymmetric collage; never repeat an image within the active dashboard page."""
    active_page = str(page) if "page" in globals() else "default"
    if st.session_state.get("_h360_gallery_page") != active_page:
        st.session_state["_h360_gallery_page"] = active_page
        st.session_state["_h360_gallery_seen"] = set()
    seen = st.session_state.setdefault("_h360_gallery_seen", set())
    unique_items = []
    for item in items:
        if len(item) < 2:
            continue
        image_url = str(item[1]).split("?")[0]
        if image_url in seen:
            continue
        seen.add(image_url)
        unique_items.append(item)
    items = unique_items
    if not items:
        return
    st.markdown(
        f'<div class="ptitle" style="font-size:13px;margin:18px 0 11px">{html.escape(title)}</div>',
        unsafe_allow_html=True
    )
    cards = []
    layouts = [("feature", 3), ("tall", 3), ("wide", 2), ("wide", 2),
               ("compact", 2), ("compact", 2), ("wide", 2)]
    for idx, (label, url) in enumerate(items):
        safe_url = html.escape(str(url), quote=True)
        safe_label = html.escape(str(label))
        variant, rows = layouts[idx % len(layouts)]
        cards.append(
            f'<div class="h360-photo {variant}" style="--photo-rows:{rows}">'
            f'<img src="{safe_url}" alt="{safe_label}" loading="lazy" referrerpolicy="no-referrer">'
            f'<div class="h360-photo-shade"></div>'
            f'<div class="h360-photo-label">{safe_label}</div></div>'
        )
    st.markdown('<div class="h360-photo-mosaic">' + ''.join(cards) + '</div>',
                unsafe_allow_html=True)


AGE_LABELS = ["0–18", "19–30", "31–45", "46–60", "60+"]


def hbar(series, title, color="#26d9d2", top=12, height=None, x_title="Patients"):
    s = pd.Series(series).dropna()
    s = s[s > 0].sort_values(ascending=False).head(top)
    st.markdown(f'<div class="ptitle">{title}</div>', unsafe_allow_html=True)
    if s.empty:
        st.info("No data for the current selection.")
        return
    df = pd.DataFrame({"Label": s.index.astype(str), "Count": s.values.astype(float)})
    base = alt.Chart(df).encode(y=alt.Y("Label:N", sort="-x", title=None),
                                x=alt.X("Count:Q", title=x_title))
    bars = base.mark_bar(cornerRadiusTopRight=5, cornerRadiusBottomRight=5, color=color, size=18).encode(
        tooltip=[alt.Tooltip("Label:N"), alt.Tooltip("Count:Q", format=",.0f")])
    labels = base.mark_text(align="left", dx=5, color="#eaf4ff", fontSize=11, fontWeight="bold").encode(
        text=alt.Text("Count:Q", format=",.0f"))
    show_chart(style_chart(bars + labels, height or max(200, 30 * len(df) + 40)))


def stacked_bar(df, x, group, title, order=None, height=300):
    st.markdown(f'<div class="ptitle">{title}</div>', unsafe_allow_html=True)
    if df.empty:
        st.info("No data for the current selection.")
        return
    data = df.groupby([x, group]).size().reset_index(name="Patients")
    chart = alt.Chart(data).mark_bar(cornerRadiusTopLeft=3, cornerRadiusTopRight=3).encode(
        x=alt.X(f"{x}:N", sort=order, title=None, axis=alt.Axis(labelAngle=0)),
        y=alt.Y("Patients:Q", title="Patients"),
        color=alt.Color(f"{group}:N", scale=alt.Scale(range=PALETTE), title=None),
        tooltip=[alt.Tooltip(f"{x}:N"), alt.Tooltip(f"{group}:N"), alt.Tooltip("Patients:Q")])
    show_chart(style_chart(chart, height))


def heatmap(df, x, y, title, height=300):
    st.markdown(f'<div class="ptitle">{title}</div>', unsafe_allow_html=True)
    if df.empty:
        st.info("No data for the current selection.")
        return
    data = df.groupby([x, y]).size().reset_index(name="Patients")
    base = alt.Chart(data).encode(x=alt.X(f"{x}:N", title=None, axis=alt.Axis(labelAngle=-30)),
                                  y=alt.Y(f"{y}:N", title=None))
    rect = base.mark_rect(cornerRadius=4).encode(
        color=alt.Color("Patients:Q", scale=alt.Scale(range=["#12304a", "#26d9d2", "#ffc36b"]), title="Patients"),
        tooltip=[alt.Tooltip(f"{x}:N"), alt.Tooltip(f"{y}:N"), alt.Tooltip("Patients:Q")])
    txt = base.mark_text(color="#ffffff", fontSize=11, fontWeight="bold").encode(text=alt.Text("Patients:Q"))
    show_chart(style_chart(rect + txt, height))


def as_list(v, empty="None recorded"):
    if v is None:
        return [empty]
    if isinstance(v, dict):
        items = [str(x) for x in v.values()]
    elif isinstance(v, (list, tuple, set)):
        items = [str(x) for x in v]
    else:
        items = [str(v)]
    items = [i.strip() for i in items if i and i.strip() and i.strip().lower() not in ("—", "none", "nan", "null")]
    return items or [empty]


def _flatten_values(raw):
    """Flatten nested clinical values into readable scalar strings (never Python dict text)."""
    if raw is None:
        return []
    if isinstance(raw, dict):
        preferred = ["disease_name", "disease", "condition", "diagnosis", "medical_condition",
                     "medicine_name", "medicine", "drug_name", "drug", "name", "title", "value"]
        selected = [raw[k] for k in raw if norm(k) in {norm(x) for x in preferred}]
        source = selected if selected else list(raw.values())
        out = []
        for item in source:
            out.extend(_flatten_values(item))
        return out
    if isinstance(raw, (list, tuple, set)):
        out = []
        for item in raw:
            out.extend(_flatten_values(item))
        return out
    text = str(raw).strip()
    return [] if text.lower() in ("", "none", "null", "nan", "—", "unknown") else [text]


def _id_key(v):
    """Normalize numeric/string patient IDs so 1004, 1004.0 and '1004' join safely."""
    if v is None:
        return None
    text = str(v).strip()
    if not text:
        return None
    try:
        number = float(text)
        if number.is_integer():
            return str(int(number))
    except (TypeError, ValueError):
        pass
    return text.casefold()


def _patient_related(pid, records):
    matches = []
    target = _id_key(pid)
    if target is None:
        return matches
    for record in records:
        related_id = value(record, ["patient_id", "patientid", "patientId", "patient_no", "patient_number", "patientid_fk"], None)
        if _id_key(related_id) == target:
            matches.append(record)
    return matches


def is_placeholder_medicine(name):
    """Reject generic demo labels such as Medicine A / Anti Med B; retain real recorded drug names."""
    text = re.sub(r"\s+", " ", str(name or "").strip()).casefold()
    return bool(re.fullmatch(r"(?:medicine|medication|med|drug|anti[ -]?med(?:icine)?|anti[ -]?drug)\s*[-_: ]*([a-z]|[0-9]+)", text))


def has_placeholder_medicine(value):
    if isinstance(value, dict):
        return any(has_placeholder_medicine(v) for k, v in value.items()
                   if any(token in norm(k) for token in ("medicine", "medication", "drug")))
    if isinstance(value, (list, tuple, set)):
        return any(has_placeholder_medicine(v) for v in value)
    return is_placeholder_medicine(value)


def medicine_info(p, related_rows=None, medicine_catalogue_rows=None):
    """Read only actual named medicines from profile, prescription and optional catalogue records."""
    related_rows = related_rows or []
    medicine_catalogue_rows = medicine_catalogue_rows or []
    items, doses, durs = [], [], []
    medicine_keys = [
        "prescriptions", "prescription", "medicines", "medicine", "medication", "medications",
        "drug", "drugs", "prescribed_medicines", "medications_prescribed", "medicine_details",
        "medication_details", "drug_details", "treatment"
    ]
    for source in [p] + list(related_rows):
        raw = value(source, medicine_keys, None)
        direct_name = value(source, ["medicine_name", "medication_name", "drug_name", "medicine", "drug"], None)
        if raw is not None:
            items.extend(raw if isinstance(raw, (list, tuple, set)) else [raw])
        elif direct_name is not None:
            items.append(direct_name)
        # Also support schemas that store the medicine ID separately from its name.
        med_id = value(source, ["medicine_id", "medication_id", "drug_id", "medicine_code"], None)
        if med_id is not None:
            for catalogue in medicine_catalogue_rows:
                cat_id = value(catalogue, ["medicine_id", "medication_id", "drug_id", "medicine_code", "id", "code"], None)
                if cat_id is not None and str(cat_id).strip() == str(med_id).strip():
                    items.append(catalogue)
    names = []
    for item in items:
        if isinstance(item, dict):
            name = value(item, ["medicine_name", "medication_name", "drug_name", "medicine", "medication", "drug", "name", "title"], None)
            dose = value(item, ["dosage", "dose", "strength", "quantity_per_dose"], None)
            duration = value(item, ["duration", "days", "duration_days", "course_duration"], None)
            names.extend(_flatten_values(name))
            doses.extend(_flatten_values(dose))
            durs.extend(_flatten_values(duration))
        else:
            names.extend(_flatten_values(item))
    names = list(dict.fromkeys(x for x in names if x and not is_placeholder_medicine(x)))
    doses = list(dict.fromkeys(x for x in doses if x))
    durs = list(dict.fromkeys(x for x in durs if x))
    return (names, ", ".join(doses) or "—", ", ".join(durs) or "—")


def med_frame(rows, history_rows=None, prescription_rows=None, disease_rows=None, medicine_catalogue_rows=None):
    """Build one patient row and safely join clinical data using the stored patient identifiers."""
    history_rows = history_rows or []
    prescription_rows = prescription_rows or []
    disease_rows = disease_rows or []
    medicine_catalogue_rows = medicine_catalogue_rows or []

    disease_names = {}
    for disease in disease_rows:
        did = value(disease, ["disease_id", "diseaseid", "disease_code", "id", "code"], None)
        dname = value(disease, ["disease_name", "diseasename", "disease", "condition", "condition_name", "diagnosis", "name", "title"], None)
        if did is not None and dname is not None:
            disease_names[str(did).strip()] = str(dname).strip()

    recs = []
    for p in rows:
        pid = value(p, ["patient_id", "patientid", "id", "patient_no", "patient_number"], "—")
        related_history = _patient_related(pid, history_rows)
        related_prescriptions = _patient_related(pid, prescription_rows)

        conditions = []
        condition_keys = ["medical_history", "medicalhistory", "history", "condition", "conditions",
                          "diagnosis", "disease", "disease_name", "medical_condition", "diagnoses",
                          "health_conditions", "past_illness", "illness", "disease_name_list",
                          "disease_ids", "condition_name", "diagnosed_with", "problem", "problems"]
        for source in [p] + related_history:
            for key in condition_keys:
                raw = value(source, [key], None)
                conditions.extend(_flatten_values(raw))
            did = value(source, ["disease_id", "diseaseid", "disease_code"], None)
            if did is not None and str(did).strip() in disease_names:
                conditions.append(disease_names[str(did).strip()])
        conditions = list(dict.fromkeys(x for x in conditions if x)) or ["None recorded"]

        meds, dose, dur = medicine_info(p, related_prescriptions, medicine_catalogue_rows)
        age = value(p, ["age", "patient_age", "patientage", "years_old"], None)
        gender = value(p, ["gender", "sex", "patient_gender", "patientgender"], "Unknown")
        blood = value(p, ["blood_group", "bloodgroup", "blood_type", "blood", "bloodgroup_type"], "Unknown")
        recs.append({
            "PatientID": str(pid),
            "Patient": str(value(p, ["patient_name", "name", "full_name", "patientname"], "Unknown patient")),
            "Age": age,
            "Gender": str(gender),
            "Blood": str(blood),
            "Conditions": conditions,
            "Medicines": meds, "Dosage": dose, "Duration": dur,
        })

    columns = ["PatientID", "Patient", "Age", "Gender", "Blood", "Conditions", "Medicines", "Dosage", "Duration", "AgeGroup"]
    df = pd.DataFrame(recs)
    if df.empty:
        return pd.DataFrame(columns=columns)
    for col in columns[:-1]:
        if col not in df.columns:
            df[col] = pd.NA
    df["Age"] = pd.to_numeric(df["Age"], errors="coerce")
    df["Conditions"] = df["Conditions"].apply(lambda x: x if isinstance(x, list) else ["None recorded"])
    df["Medicines"] = df["Medicines"].apply(lambda x: x if isinstance(x, list) else [])
    df["Medicines"] = df["Medicines"].apply(lambda xs: [m for m in xs if not is_placeholder_medicine(m)])
    df["AgeGroup"] = pd.cut(df["Age"], bins=[0, 18, 30, 45, 60, 120], labels=AGE_LABELS,
                            include_lowest=True).astype(object).fillna("Unknown")
    return df[columns]


def patient_card(r):
    esc = lambda x: html.escape(str(x))
    age = "—" if pd.isna(r["Age"]) else str(int(r["Age"]))
    conds = "".join(f'<span class="chip c1">{esc(c)}</span>' for c in r["Conditions"])
    return (f'<div class="pcard"><div class="pname">{esc(r["Patient"])}</div>'
            f'<div class="pid">ID · {esc(r["PatientID"])}</div>'
            f'<div class="pmeta"><span>AGE<b>{age}</b></span><span>GENDER<b>{esc(r["Gender"])}</b></span>'
            f'<span>BLOOD<b>{esc(r["Blood"])}</b></span></div>'
            f'<div class="plabel">MEDICAL HISTORY</div><div>{conds}</div></div>')


def focus_bar(counts, selected, title, top=8, x_title="Patients"):
    s = counts[counts > 0].sort_values(ascending=False)
    st.markdown(f'<div class="ptitle">{title}</div>', unsafe_allow_html=True)
    if s.empty:
        st.info("No data for this chart.")
        return
    keep = list(s.head(top).index)
    if selected in s.index and selected not in keep:
        keep.append(selected)
    s = s.loc[keep]
    df = pd.DataFrame({"Label": [str(i) for i in s.index], "Count": s.values.astype(float),
                       "Role": ["This patient" if i == selected else "Other patients" for i in s.index]})
    base = alt.Chart(df).encode(y=alt.Y("Label:N", sort="-x", title=None), x=alt.X("Count:Q", title=x_title))
    bars = base.mark_bar(cornerRadiusTopRight=5, cornerRadiusBottomRight=5, size=16).encode(
        color=alt.Color("Role:N", scale=alt.Scale(domain=["This patient", "Other patients"], range=["#ffc36b", "#2a9fa0"]),
                        legend=alt.Legend(title=None)),
        tooltip=[alt.Tooltip("Label:N"), alt.Tooltip("Count:Q", format=",.0f"), alt.Tooltip("Role:N")])
    labels = base.mark_text(align="left", dx=5, color="#eaf4ff", fontSize=11, fontWeight="bold").encode(
        text=alt.Text("Count:Q", format=",.0f"))
    show_chart(style_chart(bars + labels, max(200, 30 * len(df) + 60)))


def age_focus(frame, age):
    st.markdown('<div class="ptitle">AGE POSITION · WHERE THIS PATIENT SITS</div>', unsafe_allow_html=True)
    ages = frame["Age"].dropna()
    if ages.empty:
        st.info("No age data for this chart.")
        return
    width = 5
    band = (ages // width * width).astype(int)
    counts = band.value_counts().sort_index()
    mine = int(age // width * width) if pd.notna(age) else None
    df = pd.DataFrame({"Band": [f"{b}–{b + width - 1}" for b in counts.index],
                       "Patients": counts.values.astype(float),
                       "Role": ["This patient" if b == mine else "Other patients" for b in counts.index]})
    chart = alt.Chart(df).mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4).encode(
        x=alt.X("Band:N", sort=None, title="Age band (years)", axis=alt.Axis(labelAngle=-40)),
        y=alt.Y("Patients:Q", title="Patients"),
        color=alt.Color("Role:N", scale=alt.Scale(domain=["This patient", "Other patients"], range=["#ffc36b", "#2a9fa0"]),
                        legend=alt.Legend(title=None)),
        tooltip=[alt.Tooltip("Band:N"), alt.Tooltip("Patients:Q", format=",.0f"), alt.Tooltip("Role:N")])
    show_chart(style_chart(chart, 260))


def vs_population(items):
    st.markdown('<div class="ptitle">THIS PATIENT VS ALL PATIENTS</div>', unsafe_allow_html=True)
    items = [(k, v) for k, v in items if v is not None]
    if not items:
        st.info("Not enough data for this chart.")
        return
    df = pd.DataFrame(items, columns=["Measure", "Percent"])
    base = alt.Chart(df).encode(y=alt.Y("Measure:N", sort=None, title=None),
                                x=alt.X("Percent:Q", title="Percent of all patients", scale=alt.Scale(domain=[0, 100])))
    bars = base.mark_bar(color="#ffc36b", cornerRadiusTopRight=5, cornerRadiusBottomRight=5, size=18)
    labels = base.mark_text(align="left", dx=5, color="#eaf4ff", fontSize=11, fontWeight="bold").encode(
        text=alt.Text("Percent:Q", format=".1f"))
    show_chart(style_chart(bars + labels, 240))


def show_patient(pid, frame):
    rows = frame[frame["PatientID"] == str(pid)] if len(frame) else frame
    if rows.empty:
        st.warning("That patient was not found in the loaded records.")
        return
    r = rows.iloc[0]
    n = len(frame)
    cond = r["Conditions"][0] if r["Conditions"] else None
    age = r["Age"]
    ages = frame["Age"].dropna()
    pct_older = float((ages < age).mean() * 100) if pd.notna(age) and len(ages) else None
    same_cond = int(frame["Conditions"].apply(lambda lst: cond in lst).sum()) if cond else 0
    same_blood = int((frame["Blood"] == r["Blood"]).sum())

    st.markdown(patient_card(r), unsafe_allow_html=True)
    m1, m2, m3 = st.columns(3)
    m1.metric("AGE", "—" if pd.isna(age) else f"{int(age)}",
              f"older than {pct_older:.0f}% of patients" if pct_older is not None else None, delta_color="off")
    m2.metric("SAME CONDITION", f"{same_cond:,}", f"{same_cond / n * 100:.1f}% of {n:,}", delta_color="off")
    m3.metric("SAME BLOOD GROUP", f"{same_blood:,}", f"{same_blood / n * 100:.1f}% of {n:,}", delta_color="off")

    cond_counts = frame.explode("Conditions")["Conditions"].value_counts()
    cond_counts = cond_counts[cond_counts.index != "None recorded"]
    blood_counts = frame["Blood"].value_counts()
    a, b = st.columns(2, gap="medium")
    with a:
        age_focus(frame, age)
    with b:
        vs_population([("Older than", pct_older), ("Same condition", same_cond / n * 100),
                       ("Same blood group", same_blood / n * 100)])
    c, d = st.columns(2, gap="medium")
    with c:
        focus_bar(cond_counts, cond, "CONDITION · HOW COMMON IS THIS PATIENT'S HISTORY")
    with d:
        focus_bar(blood_counts, r["Blood"], "BLOOD GROUP COMPARISON")
    st.markdown('<div class="ptitle">FULL RECORD</div>', unsafe_allow_html=True)
    raw = next((p for p in patients if str(value(p, ["patient_id", "id"])) == str(pid)), None)
    if raw:
        rec = readable_records([raw])[0]
        # Do not expose medication fields in the patient profile view.
        rec = {k: v for k, v in rec.items() if not any(t in norm(k) for t in ("medicine", "medication", "drug", "prescription", "dosage", "duration"))}
        show_df(pd.DataFrame({"FIELD": list(rec.keys()), "VALUE": [str(v) for v in rec.values()]}), height=260)


def request_open(pid):
    st.session_state["mr_open_req"] = str(pid)


def request_open_pick():
    v = str(st.session_state.get("mr_pick", ""))
    if " · " in v:
        st.session_state["mr_open_req"] = v.rsplit(" · ", 1)[-1]


def probe_hosts(hosts):
    out = []
    for h in hosts:
        c, up = None, False
        try:
            c = MongoClient(f"mongodb://{h}/?directConnection=true", serverSelectionTimeoutMS=700, connectTimeoutMS=700)
            c.admin.command("ping")
            up = True
        except Exception:
            pass
        finally:
            if c:
                c.close()
        out.append({"NODE": h, "ROLE": "—", "HEALTH": "UP" if up else "DOWN"})
    return out



def section(title, tag="LIVE DATABASE VIEW"):
    st.markdown(f'<div class="section"><b>{title}</b><span>{tag}</span></div>', unsafe_allow_html=True)


def panel_title(title, sub=""):
    st.markdown(f'<div class="ptitle">{title}</div><div class="psub">{sub}</div>', unsafe_allow_html=True)


def kpi_card(label, value, foot=""):
    st.markdown(f'<div class="card"><div class="klabel">{label}</div><div class="kvalue">{value}</div>'
                f'<div class="kfoot">{foot}</div></div>', unsafe_allow_html=True)


def row_line(label, value, cls=""):
    st.markdown(f'<div class="row"><span>{label}</span><b class="{cls}">{value}</b></div>', unsafe_allow_html=True)


def render_bar(data, title, x_title="", y_title="Records", height=300):
    series = data if isinstance(data, pd.Series) else pd.Series(data)
    if series.empty:
        st.info("No live records available for this chart yet.")
        return
    df = pd.DataFrame({"Category": [str(i) for i in series.index], "Value": pd.to_numeric(series.values)})
    st.markdown(f'<div class="ptitle">{title}</div>', unsafe_allow_html=True)
    chart = alt.Chart(df).mark_bar(cornerRadiusTopLeft=5, cornerRadiusTopRight=5, color="#26d9d2").encode(
        x=alt.X("Category:N", sort=None, title=x_title or None, axis=alt.Axis(labelAngle=-30)),
        y=alt.Y("Value:Q", title=y_title),
        tooltip=[alt.Tooltip("Category:N", title=x_title or "Category"), alt.Tooltip("Value:Q", title=y_title)])
    show_chart(style_chart(chart, height))


def render_pie(labels, values, title, height=320):
    pairs = [(str(l), float(v)) for l, v in zip(labels, values) if v is not None and float(v) > 0]
    if not pairs:
        st.info("No live records available for this chart yet.")
        return
    total = sum(v for _, v in pairs)
    circumference = 2 * 3.141592653589793 * 48
    offset, segments, legend = 0.0, [], []
    for i, (label, val) in enumerate(pairs):
        color = PALETTE[i % len(PALETTE)]
        length = circumference * val / total
        segments.append(f'<circle cx="60" cy="60" r="48" fill="none" stroke="{color}" stroke-width="18" '
                        f'stroke-dasharray="{length:.2f} {circumference - length:.2f}" '
                        f'stroke-dashoffset="{-offset:.2f}" transform="rotate(-90 60 60)" />')
        offset += length
        legend.append(f'<div style="display:flex;justify-content:space-between;gap:12px;margin:7px 0;color:#dcecff;font-size:13px">'
                      f'<span><i style="display:inline-block;width:9px;height:9px;border-radius:50%;background:{color};margin-right:8px"></i>{label}</span>'
                      f'<b>{val:,.0f} · {val / total * 100:.1f}%</b></div>')
    st.markdown(f'<div class="panel"><div class="ptitle">{title}</div>'
                f'<div style="display:flex;align-items:center;gap:24px;flex-wrap:wrap">'
                f'<svg viewBox="0 0 120 120" style="width:190px;max-width:45%;height:auto">{"".join(segments)}'
                f'<text x="60" y="57" text-anchor="middle" fill="#f3f8ff" font-size="13" font-weight="800">{total:,.0f}</text>'
                f'<text x="60" y="70" text-anchor="middle" fill="#91a8c2" font-size="6">TOTAL</text></svg>'
                f'<div style="flex:1;min-width:180px">{"".join(legend)}</div></div></div>', unsafe_allow_html=True)


def render_live_line(history, value_col, title, y_title, height=290):
    """Dark, multi-series time chart with a real datetime axis. Missing values stay missing."""
    if not history:
        st.info("Waiting for the first measurement…")
        return
    df = pd.DataFrame(history)
    if value_col not in df.columns:
        return
    df = df[["Time", "Series", value_col]].dropna()
    if df.empty:
        return
    st.markdown(f'<div class="ptitle">{title}</div>', unsafe_allow_html=True)
    base = alt.Chart(df).encode(
        x=alt.X("Time:T", title=None, axis=alt.Axis(format="%H:%M:%S", labelAngle=-40, tickCount=8)),
        y=alt.Y(f"{value_col}:Q", title=y_title, scale=alt.Scale(zero=True, nice=True)),
        color=alt.Color("Series:N", scale=alt.Scale(range=PALETTE), title=None),
        tooltip=[alt.Tooltip("Series:N"), alt.Tooltip("Time:T", format="%H:%M:%S"),
                 alt.Tooltip(f"{value_col}:Q", format=",.3f")])
    line = base.mark_line(strokeWidth=2.6, interpolate="monotone")
    pts = base.mark_circle(size=55, opacity=0.95)
    show_chart(style_chart(line + pts, height))


# ------------------------- POSTGRES HELPERS -------------------------
def pg_connect(**override):
    cfg = dict(PG_MAIN)
    cfg.update(override)
    return psycopg2.connect(host=cfg["host"], port=cfg["port"], dbname=cfg["dbname"],
                            user=cfg["user"], password=cfg["password"], connect_timeout=3)


def pg_df(sql, params=None):
    conn = pg_connect()
    try:
        return pd.read_sql_query(sql, conn, params=params)
    finally:
        conn.close()


def pg_table_names():
    try:
        df = pg_df("SELECT table_name FROM information_schema.tables WHERE table_schema='public' ORDER BY 1")
        return df["table_name"].tolist()
    except Exception:
        return []


postgres_status, postgres_error, postgres_patient_count = "OFFLINE", None, 0
try:
    _c = pg_connect()
    _cur = _c.cursor()
    _tables = pg_table_names()
    _pt = choose_name(_tables, ["patients_3nf", "patients", "patient"])
    if _pt:
        _cur.execute(f'SELECT COUNT(*) FROM "{_pt}"')
        postgres_patient_count = _cur.fetchone()[0]
    postgres_status = "ONLINE"
    _cur.close()
    _c.close()
except Exception as e:
    postgres_error = str(e)

# ------------------------- MONGO CONNECTION -------------------------
@st.cache_resource
def connect_mongo():
    c = MongoClient(MONGO_URI, serverSelectionTimeoutMS=3000)
    c.admin.command("ping")
    return c


client, mongo_error, db, db_name, collection_names = None, None, None, None, []
try:
    client = connect_mongo()
    db_names = client.list_database_names()
    db_name = choose_name(db_names, ["HOSPITAL_360", "Hospital360", "Hospital_360", "hospital360"])
    if db_name is None:
        raise RuntimeError("MongoDB connected, but no Hospital360 database was found. Available: " + ", ".join(db_names))
    db = client[db_name]
    collection_names = db.list_collection_names()
except Exception as e:
    mongo_error = str(e)
mongo_status = "ONLINE" if mongo_error is None else "OFFLINE"


def get_collection(aliases):
    if db is None:
        return None, None
    name = choose_name(collection_names, aliases)
    return (db[name], name) if name else (None, None)


patient_col, patient_collection_name = get_collection(["PATIENT PROFILES", "patient_profiles", "patients", "patient"])
disease_col, disease_collection_name = get_collection(["DISEASES", "diseases"])
history_col, history_collection_name = get_collection(["medical history", "medical_history", "medicalrecords", "medical_records", "history"])
prescription_col, prescription_collection_name = get_collection(["prescriptions", "prescription"])
medicine_catalogue_col, medicine_catalogue_name = get_collection([
    "MEDICINE CATALOGUE", "MEDICINE CATALOG", "MEDICINES", "DRUGS", "MEDICATIONS"
])


def safe_count(col):
    try:
        return col.count_documents({}) if col is not None else 0
    except Exception:
        return 0


def load_rows(col, limit=5000):
    try:
        return list(col.find({}, {"_id": 0}).limit(limit)) if col is not None else []
    except Exception:
        return []


patient_count, disease_count = safe_count(patient_col), safe_count(disease_col)
history_count, prescription_count = safe_count(history_col), safe_count(prescription_col)
medicine_catalogue_count = safe_count(medicine_catalogue_col)
patients = load_rows(patient_col)
medical_history_rows = load_rows(history_col)
prescription_rows = load_rows(prescription_col)
disease_catalogue_rows = load_rows(disease_col)
medicine_catalogue_rows = load_rows(medicine_catalogue_col)


def value(row, keys, default="—"):
    for k in keys:
        if k in row and row[k] not in (None, ""):
            return row[k]
    lookup = {norm(k): v for k, v in row.items()}
    for k in keys:
        v = lookup.get(norm(k))
        if v not in (None, ""):
            return v
    return default


def age_buckets(patient_rows):
    ages = pd.to_numeric(pd.Series([value(p, ["age", "patient_age", "patientage", "years_old"], None) for p in patient_rows]), errors="coerce").dropna()
    if not len(ages):
        return ages, None
    b = pd.cut(ages, bins=[0, 18, 30, 45, 60, 120], labels=["0–18", "19–30", "31–45", "46–60", "60+"], include_lowest=True)
    return ages, b.value_counts().sort_index()


# ------------------------- REPLICATION READERS -------------------------
def get_pg_replica_status(name, port, sub):
    r = {"name": name, "port": port, "sub": sub, "online": False, "healthy": False, "subscription": "NOT FOUND",
         "ready_tables": 0, "total_tables": 0, "lag_bytes": None, "message_age": None, "error": None}
    conn = None
    try:
        conn = psycopg2.connect(host="localhost", port=port, dbname="hospital360", user="postgres",
                                password=PG_REPLICA_PASSWORD, connect_timeout=3)
        r["online"] = True
        cur = conn.cursor()
        cur.execute("""
            SELECT s.subenabled, COUNT(r.srrelid), COUNT(r.srrelid) FILTER (WHERE r.srsubstate = 'r'),
                   st.received_lsn::text, st.latest_end_lsn::text, st.last_msg_receipt_time
            FROM pg_subscription s
            LEFT JOIN pg_subscription_rel r ON r.srsubid = s.oid
            LEFT JOIN pg_stat_subscription st ON st.subid = s.oid
            WHERE s.subname = %s
            GROUP BY s.subenabled, st.received_lsn, st.latest_end_lsn, st.last_msg_receipt_time""", (sub,))
        row = cur.fetchone()
        if row:
            enabled, total, ready, received, latest, last_msg = row
            r["subscription"] = "ENABLED" if enabled else "DISABLED"
            r["total_tables"], r["ready_tables"] = int(total or 0), int(ready or 0)
            if received and latest:
                cur.execute("SELECT GREATEST(0, pg_wal_lsn_diff(%s::pg_lsn, %s::pg_lsn))", (latest, received))
                r["lag_bytes"] = float(cur.fetchone()[0] or 0)
            if last_msg:
                cur.execute("SELECT GREATEST(0, EXTRACT(EPOCH FROM (clock_timestamp() - %s)))", (last_msg,))
                r["message_age"] = float(cur.fetchone()[0] or 0)
            r["healthy"] = bool(enabled and total > 0 and ready == total)
        else:
            r["error"] = f"Subscription {sub} was not found"
        cur.close()
    except Exception as exc:
        r["error"] = str(exc)
    finally:
        if conn:
            conn.close()
    return r


def get_publisher_metrics():
    """Return only the logical subscriber WAL gap; physical replay/flush lag is intentionally excluded."""
    out = {}
    conn = None
    try:
        conn = pg_connect()
        cur = conn.cursor()
        cur.execute("""SELECT application_name, state,
                              GREATEST(0, COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), flush_lsn), 0))
                       FROM pg_stat_replication""")
        for app, state, gap in cur.fetchall():
            out[app] = {"state": state, "gap": float(gap or 0)}
        cur.close()
    except Exception:
        # Replication telemetry is optional; the subscriber-side logical status remains available.
        pass
    finally:
        if conn:
            conn.close()
    return out


def mongos_online():
    c = None
    try:
        c = MongoClient(MONGOS_URI, serverSelectionTimeoutMS=800)
        c.admin.command("ping")
        return True
    except Exception:
        return False
    finally:
        if c:
            c.close()


def _port_open(p):
    try:
        with socket.create_connection(("localhost", p), timeout=0.25):
            return True
    except OSError:
        return False


def _probe_node(p):
    c = None
    try:
        c = MongoClient(f"mongodb://localhost:{p}/?directConnection=true", serverSelectionTimeoutMS=1200)
        h = c.admin.command("hello")
        return {"port": p, "set": h.get("setName"), "me": h.get("me"), "router": h.get("msg") == "isdbgrid"}
    except Exception:
        return None
    finally:
        if c:
            c.close()


def local_mongo_nodes():
    """MongoDB nodes published on this PC and the replica set each one says it belongs to (cached 25 s)."""
    cached = st.session_state.get("local_nodes_cache")
    if cached and time.time() - cached[0] < 25:
        return cached[1]
    ports = [p for r in LOCAL_PORT_RANGES for p in r]
    with ThreadPoolExecutor(max_workers=48) as pool:
        open_ports = [p for p, ok in zip(ports, pool.map(_port_open, ports)) if ok]
        nodes = [n for n in pool.map(_probe_node, open_ports) if n]
    st.session_state["local_nodes_cache"] = (time.time(), nodes)
    return nodes


def read_mongo_replica(rs_name, hosts, label=None, direct=False):
    """Ask the members themselves (replSetGetStatus). HEALTHY only if every configured member is up with the right role.
    If the members cannot be reached from this PC the result is marked unverified, never healthy."""
    res = {"name": label or rs_name, "rs": rs_name, "hosts": hosts, "connected": False, "healthy": False,
           "members": [], "primary": 0, "secondary": 0, "max_lag": None, "ping_ms": None, "error": None,
           "reachable": False, "unverified": False, "kind": "shard", "mongos_readable": None}
    local = []
    if direct:
        candidates = list(hosts)
    else:
        local = [f"localhost:{n['port']}" for n in local_mongo_nodes() if n["set"] == rs_name]
        candidates = list(local)
        if not local:
            fails = st.session_state.setdefault("adv_fail", {})
            if time.time() > fails.get(rs_name, 0):
                candidates = list(hosts)
    for h in candidates:
        conn = None
        try:
            conn = MongoClient(f"mongodb://{h}/?directConnection=true", serverSelectionTimeoutMS=1500)
            t0 = datetime.now()
            conn.admin.command("ping")
            res["reachable"] = True
            status = conn.admin.command("replSetGetStatus")
            res["ping_ms"] = (datetime.now() - t0).total_seconds() * 1000
            members = status.get("members", [])
            res["connected"], res["members"] = True, members
            res["primary"] = sum(m.get("stateStr") == "PRIMARY" for m in members)
            res["secondary"] = sum(m.get("stateStr") == "SECONDARY" for m in members)
            prim = [m for m in members if m.get("stateStr") == "PRIMARY"]
            if prim:
                pt = prim[0].get("optimeDate")
                lags = [max(0.0, (pt - m["optimeDate"]).total_seconds()) for m in members if pt and m.get("optimeDate")]
                if lags:
                    res["max_lag"] = max(lags)
            res["healthy"] = (len(members) == len(hosts) and res["primary"] == 1
                              and res["secondary"] == len(members) - 1 and all(m.get("health") == 1 for m in members))
            res["error"] = None
            break
        except Exception as exc:
            res["error"] = str(exc)
        finally:
            if conn:
                conn.close()
    if not res["reachable"] and not direct and not local:
        res["unverified"] = True
        st.session_state.setdefault("adv_fail", {})[rs_name] = time.time() + 60
    return res


def mongo_topology():
    """Replica sets as the live cluster reports them (shards + config servers). Falls back to configured ports."""
    router = None
    try:
        router = MongoClient(MONGOS_URI, serverSelectionTimeoutMS=1500)
        router.admin.command("ping")
        sets = []
        for sh in router.admin.command("listShards").get("shards", []):
            rs, _, hosts = str(sh.get("host", "")).partition("/")
            sets.append({"label": f"SHARD · {str(sh.get('_id')).upper()}", "rs": rs or str(sh.get("_id")),
                         "hosts": [h for h in hosts.split(",") if h], "direct": False, "kind": "shard"})
        try:
            cfg = router.admin.command("getShardMap").get("map", {}).get("config")
        except Exception:
            cfg = None
        if cfg:
            rs, _, hosts = str(cfg).partition("/")
            readable = False
            try:
                router["config"]["shards"].count_documents({})
                readable = True
            except Exception:
                pass
            sets.append({"label": f"CONFIG SERVER · {(rs or 'CONFIG').upper()}", "rs": rs or "config",
                         "hosts": [h for h in hosts.split(",") if h], "direct": False, "kind": "config",
                         "mongos_readable": readable})
        return sets, True
    except Exception:
        return ([{"label": n, "rs": n, "hosts": [f"localhost:{p}", f"localhost:{p + 1}", f"localhost:{p + 2}"],
                  "direct": True, "kind": "shard"} for n, p in MONGO_SHARDS], False)
    finally:
        if router:
            router.close()


def read_topology_status():
    topo, via = mongo_topology()
    out = []
    for t in topo:
        r = read_mongo_replica(t["rs"], t["hosts"], t["label"], direct=t["direct"])
        r["kind"], r["mongos_readable"] = t.get("kind", "shard"), t.get("mongos_readable")
        out.append(r)
    return out, via


def cluster_snapshot():
    """Everything below is read from mongos / config database. Nothing is written. Unreadable parts are listed in notes."""
    snap = {"ok": False, "error": None, "version": None, "shards": [], "balancer": None, "collections": [],
            "chunks": {}, "dist": [], "counts": [], "notes": []}
    router = MongoClient(MONGOS_URI, serverSelectionTimeoutMS=2000)
    try:
        router.admin.command("ping")
        snap["ok"] = True
    except Exception as exc:
        snap["error"] = str(exc)[:160]
        router.close()
        return snap
    try:
        try:
            snap["version"] = router.server_info().get("version")
        except Exception as exc:
            snap["notes"].append(f"server version ({str(exc)[:70]})")
        try:
            snap["shards"] = router.admin.command("listShards").get("shards", [])
        except Exception as exc:
            snap["notes"].append(f"registered shards ({str(exc)[:70]})")
        try:
            snap["balancer"] = router.admin.command("balancerStatus")
        except Exception as exc:
            snap["notes"].append(f"balancer status ({str(exc)[:70]})")
        try:
            colls = [c for c in router["config"]["collections"].find({"dropped": {"$ne": True}})
                     if not str(c.get("_id", "")).startswith("config.")]
            snap["collections"] = colls
            for c in colls:
                match = {"uuid": c["uuid"]} if "uuid" in c else {"ns": c["_id"]}
                rows = router["config"]["chunks"].aggregate([{"$match": match}, {"$group": {"_id": "$shard", "chunks": {"$sum": 1}}}])
                snap["chunks"][c["_id"]] = {r["_id"]: int(r["chunks"]) for r in rows}
        except Exception as exc:
            snap["notes"].append(f"sharded collections and chunks ({str(exc)[:70]})")
        try:
            for coll in router.admin.aggregate([{"$shardedDataDistribution": {}}]):
                ns = str(coll.get("ns", ""))
                if ns.startswith("config."):
                    continue
                for sh in coll.get("shards", []):
                    snap["dist"].append({"NAMESPACE": ns, "SHARD": sh.get("shardName"),
                                         "OWNED": int(sh.get("numOwnedDocuments", 0) or 0),
                                         "ORPHANED": int(sh.get("numOrphanedDocs", 0) or 0),
                                         "SIZE": int(sh.get("ownedSizeBytes", 0) or 0)})
        except Exception as exc:
            snap["notes"].append(f"shard data distribution ({str(exc)[:70]})")
        if not snap["dist"]:
            for c in snap["collections"]:
                dbn, _, cn = str(c["_id"]).partition(".")
                try:
                    for d in router[dbn][cn].aggregate([{"$collStats": {"count": {}}}]):
                        snap["dist"].append({"NAMESPACE": c["_id"], "SHARD": d.get("shard"),
                                             "OWNED": int(d.get("count", 0) or 0), "ORPHANED": None, "SIZE": None})
                except Exception as exc:
                    snap["notes"].append(f"{c['_id']} per-shard counts ({str(exc)[:70]})")
        try:
            tdb = router[SHARDED_DB]
            sharded_ns = {c["_id"] for c in snap["collections"]}
            for cn in tdb.list_collection_names():
                if cn.startswith("system."):
                    continue
                snap["counts"].append({"COLLECTION": cn, "CLUSTER": int(tdb[cn].count_documents({})),
                                       "SHARDED": f"{SHARDED_DB}.{cn}" in sharded_ns})
        except Exception as exc:
            snap["notes"].append(f"{SHARDED_DB} collection counts ({str(exc)[:70]})")
        return snap
    finally:
        router.close()


def collect_shard_counts():
    """Read-only direct counts from each configured shard (used only when mongos is not reachable)."""
    rows = []
    for sname, port in MONGO_SHARDS:
        sc, reachable = None, False
        try:
            sc = MongoClient(f"mongodb://localhost:{port}/?directConnection=true", serverSelectionTimeoutMS=2000)
            sc.admin.command("ping")
            reachable = True
            found = False
            for dbn in sc.list_database_names():
                if dbn in ("admin", "local", "config"):
                    continue
                for cn in sc[dbn].list_collection_names():
                    found = True
                    rows.append({"SHARD": sname, "NAMESPACE": f"{dbn}.{cn}",
                                 "DOCUMENTS": int(sc[dbn][cn].estimated_document_count()), "STATE": "ONLINE"})
            if not found:
                rows.append({"SHARD": sname, "NAMESPACE": "—", "DOCUMENTS": 0, "STATE": "ONLINE"})
        except Exception:
            rows.append({"SHARD": sname, "NAMESPACE": "—", "DOCUMENTS": 0,
                         "STATE": "NOT INITIATED" if reachable else "OFFLINE"})
        finally:
            if sc:
                sc.close()
    return pd.DataFrame(rows)


def insight_row(level, title, detail):
    st.markdown(f'<div class="insight {level}"><div class="ititle">{title}</div>'
                f'<div class="idetail">{detail}</div></div>', unsafe_allow_html=True)


_frag = st.fragment(run_every=3) if hasattr(st, "fragment") else (lambda f: f)


@_frag
def pg_replication_live():
    statuses = [get_pg_replica_status(*x) for x in PG_REPLICAS]
    publisher = get_publisher_metrics()
    now_ts = pd.Timestamp.now()
    hist = st.session_state.setdefault("pg_repl_hist", [])
    for s in statuses:
        pub = publisher.get(s["sub"], {})
        gap = pub.get("gap", s["lag_bytes"])
        hist.append({"Time": now_ts, "Series": s["name"], "WAL gap (bytes)": gap,
                     "Message age (s)": s["message_age"]})
    st.session_state["pg_repl_hist"] = hist = hist[-240:]

    try:
        db_size = pg_df("SELECT pg_size_pretty(pg_database_size(current_database())) AS s")["s"].iloc[0]
    except Exception:
        db_size = "—"
    gaps = [x["lag_bytes"] for x in statuses if x["lag_bytes"] is not None]
    k1, k2, k3, k4 = st.columns(4, gap="small")
    with k1:
        kpi_card("TOTAL MONGODB DOCUMENTS", f"{patient_count + disease_count + history_count + prescription_count:,}",
                 "patients + diseases + history + prescriptions")
    with k2:
        kpi_card("ACTIVE PG REPLICAS", f"{sum(bool(x['healthy']) for x in statuses)} / {len(statuses)}", "healthy logical subscribers")
    with k3:
        kpi_card("MAX WAL GAP", f"{max(gaps):,.0f} B" if gaps else "—", "bytes behind the primary")
    with k4:
        kpi_card("POSTGRES DATABASE SIZE", db_size, "Hospital360 on the primary")

    cols = st.columns(2, gap="large")
    for col, s in zip(cols, statuses):
        with col:
            badge = "HEALTHY" if s["healthy"] else ("CHECKING" if s["online"] else "OFFLINE")
            lag = f'{s["lag_bytes"]:,.0f} bytes' if s["lag_bytes"] is not None else "—"
            age = f'{s["message_age"]:.2f}s ago' if s["message_age"] is not None else "—"
            st.markdown(f"""
            <div class="replica-card {'healthy' if s['healthy'] else ''}">
              <div class="replica-head"><div><div class="replica-name">{s['name']}</div>
              <div class="replica-sub">Local Docker Subscriber · Port {s['port']}</div></div>
              <span class="replica-badge {'' if s['online'] else 'off'}">● {badge}</span></div>
              <div class="replica-metric"><span>Replication Lag (WAL gap)</span><strong>{lag}</strong></div>
              <div class="replica-metric"><span>Last Message Received</span><strong>{age}</strong></div>
              <div class="replica-metric"><span>Standby State</span><strong>{s['subscription']}</strong></div>
              <div class="replica-metric"><span>Table Synchronization</span><strong>{s['ready_tables']}/{s['total_tables']} READY</strong></div>
            </div>""", unsafe_allow_html=True)
            if s["error"]:
                st.caption(f"{s['name']}: connection or subscription details are unavailable. Check the replica service and subscription.")

    section("POSTGRESQL LOGICAL REPLICATION · LIVE TRENDS", "AUTO-REFRESH EVERY 3s • REAL MEASURED VALUES")
    g1, g2 = st.columns(2, gap="medium")
    with g1:
        render_live_line(hist, "WAL gap (bytes)", "WAL GAP (BYTES BEHIND PRIMARY)", "Bytes")
    with g2:
        render_live_line(hist, "Message age (s)", "TIME SINCE LAST LOGICAL REPLICATION MESSAGE (SECONDS)", "Seconds")
    section("REPLICATION HEALTH INSIGHTS", "DERIVED FROM THE MEASURED VALUES ABOVE")
    for x in statuses:
        gap = x["lag_bytes"]
        if not x["online"]:
            insight_row("bad", f"{x['name']} · Offline", f"The PostgreSQL replica endpoint on port {x['port']} is not accepting connections.")
        elif not x["healthy"]:
            insight_row("warn", f"{x['name']} · Not fully synchronised",
                        f"Subscription {x['subscription']}, {x['ready_tables']}/{x['total_tables']} tables READY.")
        elif gap is not None and gap > 1048576:
            insight_row("warn", f"{x['name']} · Elevated replication lag", f"The WAL gap is {gap:,.0f} bytes behind the primary.")
        else:
            gap_txt = f"{gap:,.0f} bytes" if gap is not None else "not reported"
            insight_row("ok", f"{x['name']} · Replication healthy",
                        f"Subscription enabled, all {x['total_tables']} tables READY, WAL gap {gap_txt}.")
    st.caption("These are logical-replication indicators: subscriber WAL gap and time since the last replication message. "
               "Physical streaming replay/flush lag metrics are not shown. HEALTHY requires a live connection, "
               "an enabled subscription and all subscribed tables READY.")


@_frag
def mongo_replication_live():
    results, via_mongos = read_topology_status()
    now_ts = pd.Timestamp.now()
    hist = st.session_state.setdefault("mongo_repl_hist", [])
    for it in results:
        if it["connected"]:
            hist.append({"Time": now_ts, "Series": it["name"], "Replication lag (s)": it["max_lag"],
                         "Status round-trip (ms)": it["ping_ms"]})
    st.session_state["mongo_repl_hist"] = hist = hist[-240:]

    if via_mongos:
        st.caption("Replica sets are discovered from the live mongos router: registered shards and the config servers.")
    else:
        st.warning("mongos is not reachable. These replica sets come from the configured ports and are not confirmed as part of a cluster.")

    cols = st.columns(max(1, len(results)), gap="large")
    for col, it in zip(cols, results):
        with col:
            cfg_ok = it["unverified"] and it["kind"] == "config" and it["mongos_readable"]
            if it["healthy"]:
                badge, cls = "● HEALTHY", "ok"
            elif it["connected"]:
                badge, cls = "● DEGRADED", "warn"
            elif cfg_ok:
                badge, cls = "● CONFIG DB READABLE VIA MONGOS", "ok"
            elif it["unverified"]:
                badge, cls = "● NOT VERIFIABLE FROM THIS PC", "warn"
            elif it["reachable"]:
                badge, cls = "● REACHABLE · NOT INITIATED", "warn"
            else:
                badge, cls = "● OFFLINE / NOT CONFIGURED", "bad"
            host_line = ", ".join(it["hosts"]) if it["hosts"] else "no hosts reported"
            prim_txt = "—" if it["unverified"] else it["primary"]
            sec_txt = "—" if it["unverified"] else it["secondary"]
            nodes_txt = len(it["hosts"]) if it["unverified"] else len(it["members"])
            st.markdown(f"""
            <div class="panel" style="min-height:150px">
              <div style="display:flex;justify-content:space-between;align-items:center">
                <div class="ptitle">{it['name']}</div><span class="{cls}">{badge}</span></div>
              <div class="psub">MongoDB replica set {it['rs']} · {host_line}</div>
              <div style="display:flex;gap:28px;margin-top:16px">
                <div><div class="klabel">PRIMARY</div><div class="kvalue">{prim_txt}</div></div>
                <div><div class="klabel">SECONDARY</div><div class="kvalue">{sec_txt}</div></div>
                <div><div class="klabel">TOTAL NODES</div><div class="kvalue">{nodes_txt}</div></div>
              </div></div>""", unsafe_allow_html=True)
            if it["members"]:
                prim_t = next((m.get("optimeDate") for m in it["members"] if m.get("stateStr") == "PRIMARY"), None)
                member_rows = []
                for m in it["members"]:
                    ot = m.get("optimeDate")
                    lag = max(0.0, (prim_t - ot).total_seconds()) if prim_t and ot else None
                    member_rows.append({"NODE": m.get("name", "Unknown"), "ROLE": m.get("stateStr", "UNKNOWN"),
                                        "HEALTH": "HEALTHY" if m.get("health") == 1 else "DOWN",
                                        "LAG (s)": None if lag is None else round(lag, 3)})
                show_df(pd.DataFrame(member_rows))
            elif it["unverified"]:
                show_df(pd.DataFrame([{"NODE": h, "ROLE": "—", "HEALTH": "UNVERIFIED"} for h in it["hosts"]]))
                st.caption("These member names only exist inside Docker, and none of their published ports on this PC "
                           "belongs to this replica set, so no member health is claimed. "
                           "Add the published ports to LOCAL_PORT_RANGES at the top of the file to verify them.")
            else:
                show_df(pd.DataFrame(probe_hosts(it["hosts"])))
                st.caption("Live port probes only. Nothing is assumed."
                           + (f" Last error: {it['error'][:120]}" if it["error"] else ""))

    section("MONGODB REPLICATION · LIVE TRENDS", "AUTO-REFRESH EVERY 3s • REAL MEASURED VALUES")
    a1, b1 = st.columns(2, gap="medium")
    with a1:
        render_live_line(hist, "Replication lag (s)", "MAX NODE LAG (SECONDS)", "Seconds")
    with b1:
        render_live_line(hist, "Status round-trip (ms)", "REPLICA-SET STATUS RESPONSE TIME (MS)", "ms")
    lag_values = [x["max_lag"] for x in results if x["max_lag"] is not None]
    m1, m2, m3 = st.columns(3)
    m1.metric("CONNECTED REPLICA SETS", sum(x["connected"] for x in results))
    m2.metric("HEALTHY REPLICA SETS", f"{sum(x['healthy'] for x in results)} / {len(results)}")
    m3.metric("MAX OBSERVED LAG", f"{max(lag_values):.3f} sec" if lag_values else "—")
    section("MONGODB REPLICATION INSIGHTS", "DERIVED FROM LIVE REPLICA-SET STATUS")
    for it in results:
        first_host = it["hosts"][0] if it["hosts"] else "?"
        if it["healthy"]:
            lag_txt = f"; maximum node lag {it['max_lag']:.3f}s." if it["max_lag"] is not None else "."
            insight_row("ok", f"{it['name']} · Replica set healthy",
                        f"1 primary and {it['secondary']} secondaries are reporting healthy" + lag_txt)
        elif it["connected"]:
            insight_row("warn", f"{it['name']} · Degraded",
                        f"{it['primary']} primary / {it['secondary']} secondary visible out of {len(it['hosts'])} configured members. Check the node table above.")
        elif it["unverified"] and it["kind"] == "config" and it["mongos_readable"]:
            insight_row("ok", f"{it['name']} · Config database readable through mongos",
                        "mongos could read the cluster metadata, which needs a working config replica set. "
                        "Individual member health is not checked because the members are not reachable from this PC.")
        elif it["unverified"]:
            insight_row("warn", f"{it['name']} · Not verifiable from this PC",
                        f"Members ({', '.join(it['hosts'])}) are Docker-internal names. No health is claimed.")
        elif it["reachable"]:
            insight_row("warn", f"{it['name']} · Reachable, not initiated",
                        "The nodes answer on their ports but no replica set configuration exists yet.")
        else:
            insight_row("bad", f"{it['name']} · Offline", f"Nothing is answering at {first_host}.")


# ------------------------- SIDEBAR -------------------------
with st.sidebar:
    st.markdown('<div class="brand">✚ HOSPITAL<span>360</span></div><div class="brandsub">ENTERPRISE DATA COMMAND</div>', unsafe_allow_html=True)
    st.markdown('<div class="eyebrow">MAIN WORKSPACE</div>', unsafe_allow_html=True)
    ALL_PAGES = ["◈  Command Center", "▦  Patient Intelligence", "✚  Medical Records",
                 "⌁  Appointments", "♙  Doctors", "▣  Billing & Payments", "▤  Analytics & Reports",
                 "◉  Database Operations", "◉  Replication Health",
                 "⌁  Slow Queries", "⚖  Shard Balance", "✦  Index Advisor"]
    CORE_PAGES = ALL_PAGES[-4:]
    show_all = st.checkbox("Show all modules", value=False, key="show_all_modules")
    page = st.radio("Navigation", ALL_PAGES if show_all else CORE_PAGES, label_visibility="collapsed")
    if st.button("↻ REFRESH LIVE DATA"):
        st.rerun()
    st.markdown('<div class="eyebrow">LIVE INFRASTRUCTURE</div>', unsafe_allow_html=True)
    row_line("MongoDB service", mongo_status, "ok" if mongo_error is None else "bad")
    row_line("PostgreSQL service", postgres_status, "ok" if postgres_status == "ONLINE" else "bad")
    row_line("Active database", db_name or "NOT FOUND")
    _mg = mongos_online()
    row_line("Mongos router", "ONLINE" if _mg else "OFFLINE", "ok" if _mg else "bad")
    row_line("Collections detected", len(collection_names))
    st.markdown('<div class="eyebrow">PROJECT</div>', unsafe_allow_html=True)
    st.caption("Hospital360 · Database Management System")
    st.caption("Only actual database records are displayed.")

now = datetime.now()
st.markdown(f'<div class="hero"><div><div class="herotitle">HOSPITAL360 <span style="color:#26d9d2">/</span> {page.split("  ")[-1].upper()}</div>'
            f'<div class="herosub">PATIENT INTELLIGENCE  •  CLINICAL RECORDS  •  DATABASE PERFORMANCE  •  OPERATIONS</div></div>'
            f'<div style="text-align:right"><span class="live">● COMMAND ONLINE</span>'
            f'<div class="herosub">{now.strftime("%d %b %Y  |  %I:%M:%S %p")}</div></div></div>', unsafe_allow_html=True)

if mongo_error:
    st.info("MongoDB is not reachable. Patient and clinical collection views will remain empty until the service is online.")

# ------------------------- COMMAND CENTER -------------------------
if page == "◈  Command Center":
    visual_banner("hospital", "Hospital Operations Center", "Live patient services, clinical records and database operations")
    photo_gallery("HOSPITAL ENVIRONMENT & PATIENT CARE", [
        ("Hospital corridor", HOSPITAL_PHOTOS["corridor"]),
        ("Doctor consultation", HOSPITAL_PHOTOS["consultation"]),
        ("Patient ward", HOSPITAL_PHOTOS["ward"]),
        ("Bedside patient care", HOSPITAL_PHOTOS["bedside"]),
    ], columns=2, height=235, note="Illustrative healthcare photography · images are not photographs of your project database patients or your own hospital.")
    section("EXECUTIVE OPERATIONS OVERVIEW", "REAL COUNTS • NO SAMPLE VALUES")
    c1, c2, c3, c4 = st.columns(4, gap="small")
    with c1:
        kpi_card("MONGODB", mongo_status, "Hospital360 database")
    with c2:
        kpi_card("POSTGRESQL", postgres_status, f"{postgres_patient_count:,} patients in relational store")
    with c3:
        kpi_card("MONGO PATIENT PROFILES", f"{patient_count:,}", patient_collection_name or "collection not found")
    with c4:
        kpi_card("CLINICAL DOCUMENTS", f"{disease_count + history_count + prescription_count:,}", "diseases + history + prescriptions")
    row_line("PostgreSQL endpoint", f'localhost:{PG_MAIN["port"]} • {postgres_status}', "ok" if postgres_status == "ONLINE" else "bad")
    row_line("PostgreSQL logical replicas", "5433 / 5434 · see Replication Health")

    photo_gallery("A CLOSER LOOK AT HOSPITAL CARE", [
        ("Clinical team", HOSPITAL_PHOTOS["team"]),
        ("Diagnostic imaging", HOSPITAL_PHOTOS["ct"]),
        ("Patient care", HOSPITAL_PHOTOS["nurse"]),
    ], columns=2, height=210)
    section("CLINICAL INTELLIGENCE & PLATFORM TELEMETRY")
    a, b, c = st.columns([1.15, 1.05, 1], gap="small")
    with a:
        panel_title("PATIENT AGE DISTRIBUTION", "Calculated from actual patient profile fields")
        _, buckets = age_buckets(patients)
        if buckets is not None:
            render_bar(buckets, "AGE GROUPS", "Age group", "Patients", 280)
        else:
            st.info("No usable age field found in the loaded patient records.")
    with b:
        panel_title("DATABASE HEALTH", "Connection and collection discovery")
        for label, status in [("MongoDB", "CONNECTED" if mongo_error is None else "DISCONNECTED"),
                              ("Hospital360 database", db_name or "NOT FOUND"),
                              ("PostgreSQL", postgres_status),
                              ("Patient collection", patient_collection_name or "NOT FOUND"),
                              ("Disease collection", disease_collection_name or "NOT FOUND")]:
            row_line(label, status, "ok" if status in ("CONNECTED", "ONLINE") else "warn")
    with c:
        panel_title("DATA FOOTPRINT", "Actual document distribution")
        render_bar(pd.Series({"Patients": patient_count, "Diseases": disease_count, "History": history_count,
                              "Prescriptions": prescription_count}), "DOCUMENTS PER COLLECTION", "Collection", "Documents", 280)

    section("LIVE PATIENT DIRECTORY", "LATEST 20 ACTUAL RECORDS")
    if patients:
        show_df(pd.DataFrame([{"PATIENT ID": value(p, ["patient_id", "id"]),
                               "PATIENT NAME": value(p, ["patient_name", "name", "full_name", "patientname"]),
                               "AGE": value(p, ["age", "patient_age"]), "GENDER": value(p, ["gender", "sex"]),
                               "BLOOD GROUP": value(p, ["blood_group", "bloodgroup", "blood_type"])} for p in patients[:20]]), height=390)
    else:
        st.warning("Patient collection not found or empty. See Database Operations for detected collections.")

# ------------------------- PATIENT INTELLIGENCE -------------------------
elif page == "▦  Patient Intelligence":
    visual_banner("patient", "Patient Intelligence", "Search patient profiles together with linked medical history")
    photo_gallery("PATIENT CARE & DOCTOR CONSULTATION", [
        ("Outpatient consultation", HOSPITAL_PHOTOS["outpatient"]),
        ("Nursing care", HOSPITAL_PHOTOS["nurse"]),
    ], columns=2, height=235, note="Illustrative reference photos only; patient profiles below are loaded from your live MongoDB data.")
    section("PATIENT INTELLIGENCE CENTER", "SEARCH • FILTER • PROFILE")
    clinical_frame = med_frame(patients, medical_history_rows, prescription_rows, disease_catalogue_rows, medicine_catalogue_rows)
    clinical_lookup = {str(r["PatientID"]): r for _, r in clinical_frame.iterrows()} if not clinical_frame.empty else {}
    search = st.text_input("Search patient, ID or clinical details", placeholder="Try a patient ID, name, disease, age, gender or blood group")
    filtered = []
    terms = [x.casefold() for x in search.strip().split() if x]
    for patient in patients:
        pid = str(value(patient, ["patient_id", "patientid", "id", "patient_no", "patient_number"], "—"))
        profile_text = " ".join(str(fmt_value(v)) for k, v in patient.items() if k != "_id" and not hidden_field(k))
        clinical = clinical_lookup.get(pid)
        clinical_text = ""
        if clinical is not None:
            clinical_text = " ".join([str(clinical.get("Patient", "")), str(clinical.get("PatientID", "")),
                                      str(clinical.get("Age", "")), str(clinical.get("Gender", "")),
                                      str(clinical.get("Blood", "")), " ".join(clinical.get("Conditions", []))])
        combined = (profile_text + " " + clinical_text).casefold()
        if not terms or all(term in combined for term in terms):
            filtered.append(patient)
    x, y, z, w = st.columns(4)
    x.metric("TOTAL PATIENTS", patient_count)
    y.metric("MATCHED", len(filtered))
    z.metric("LOADED", len(patients))
    w.metric("DATABASE", db_name or "Not found")
    left, right = st.columns([1.55, 1], gap="small")
    with left:
        panel_title("PATIENT MASTER REGISTER", "Searchable directory · phone field intentionally omitted")
        if filtered:
            show_df(pd.DataFrame([{"ID": value(p, ["patient_id", "patientid", "id"]),
                                   "NAME": value(p, ["patient_name", "name", "full_name", "patientname"]),
                                   "AGE": value(p, ["age", "patient_age"]),
                                   "GENDER": value(p, ["gender", "sex"]),
                                   "BLOOD GROUP": value(p, ["blood_group", "bloodgroup", "blood_type"]),
                                   "MEDICAL HISTORY": ", ".join(clinical_lookup.get(str(value(p, ["patient_id", "patientid", "id"])), {}).get("Conditions", [])) if clinical_lookup.get(str(value(p, ["patient_id", "patientid", "id"]))) is not None else "—"}
                                  for p in filtered]), height=550)
        else:
            st.info("No matching patient records. Clear the search or try a value present in the database.")
    with right:
        panel_title("PROFILE INSPECTOR", "Field-by-field view without JSON or phone fields")
        if filtered:
            idx = st.selectbox("Select patient", range(len(filtered)),
                               format_func=lambda i: f'{value(filtered[i], ["patient_name", "name", "full_name"])} · {value(filtered[i], ["patient_id", "id"])}')
            chosen = filtered[idx]
            st.markdown(f'<div class="kvalue">{html.escape(str(value(chosen, ["patient_name", "name", "full_name"])))}</div>'
                        f'<div class="kfoot">PATIENT ID · {html.escape(str(value(chosen, ["patient_id", "id"])))}</div><hr>', unsafe_allow_html=True)
            show_df(pd.DataFrame([{"PROFILE FIELD": pretty(k).upper(), "RECORDED VALUE": str(fmt_value(v))}
                                  for k, v in chosen.items() if k != "_id" and not hidden_field(k)
                                  and not any(token in norm(k) for token in ("medicine", "medication", "drug", "prescription", "dosage", "duration"))]), height=410)
        else:
            st.info("Patient profile unavailable.")

# ------------------------- MEDICAL RECORDS -------------------------
elif page == "✚  Medical Records":
    visual_banner("patient", "Clinical Records", "Verified patient profiles, diagnoses and medical history")
    photo_gallery("DIAGNOSTICS & CLINICAL IMAGING REFERENCE", [
        ("CT imaging room", HOSPITAL_PHOTOS["ct"]),
        ("Diagnostic reporting workstation", HOSPITAL_PHOTOS["diagnostics"]),
        ("Chest X-ray reference", CLINICAL_REFERENCE_PHOTOS[0][1]),
        ("Radiology / MRI reference", CLINICAL_REFERENCE_PHOTOS[1][1]),
    ], columns=2, height=225, note="Clinical reference images only. These are not individual patient scans, diagnoses, or reports from your MongoDB records.")
    section("CLINICAL RECORDS & MEDICAL HISTORY ANALYTICS", "LIVE MONGODB DATA • SELECT ANY FILTER • EVERYTHING UPDATES INSTANTLY")
    metric_items = [("PATIENT PROFILES", patient_count), ("DISEASE CATALOG", disease_count),
                    ("MEDICAL HISTORY", history_count)]
    for col, (label, number) in zip(st.columns(len(metric_items)), metric_items):
        col.metric(label, f"{number:,}")

    mf = med_frame(patients, medical_history_rows, prescription_rows, disease_catalogue_rows, medicine_catalogue_rows)
    # Enforce a stable schema so absent MongoDB fields never cause KeyError in filters/charts.
    required_mf_columns = {
        "PatientID": "", "Patient": "Unknown patient", "Age": pd.NA, "Gender": "Unknown",
        "Blood": "Unknown", "Conditions": None, "AgeGroup": "Unknown"
    }
    for _col, _default in required_mf_columns.items():
        if _col not in mf.columns:
            mf[_col] = _default
    mf["Age"] = pd.to_numeric(mf["Age"], errors="coerce")
    mf["Conditions"] = mf["Conditions"].apply(lambda v: v if isinstance(v, list) else [])
    fdf = mf.copy()
    if mf.empty:
        st.warning("No patient profiles were found in MongoDB, so there is nothing to chart yet.")
    else:
        panel_title("CLINICAL FILTERS", "Options below are built from your actual MongoDB records. Leave a filter empty to include everyone.")
        if st.button("↺ CLEAR ALL FILTERS", key="mr_clear_filters"):
            for _key in ("mr_gender", "mr_blood", "mr_cond", "mr_med", "mr_age", "mr_text"):
                st.session_state.pop(_key, None)
            st.rerun()

        # Only offer real values. Do not ask the user to select placeholder values such as Unknown.
        mf = mf.copy()
        mf["Age"] = pd.to_numeric(mf["Age"], errors="coerce")
        gender_values = sorted({str(v).strip() for v in mf["Gender"] if str(v).strip() and str(v).casefold() not in ("unknown", "none", "nan", "—")})
        blood_values = sorted({str(v).strip() for v in mf["Blood"] if str(v).strip() and str(v).casefold() not in ("unknown", "none", "nan", "—")})
        all_conds = sorted({str(c).strip() for lst in mf["Conditions"] for c in lst if str(c).strip() and str(c).casefold() not in ("none recorded", "unknown", "none", "nan")})
        f1, f2, f3 = st.columns(3, gap="small")
        sel_gender = f1.multiselect("Gender", gender_values, key="mr_gender", placeholder="All genders") if gender_values else []
        sel_blood = f2.multiselect("Blood group", blood_values, key="mr_blood", placeholder="All blood groups") if blood_values else []
        sel_cond = f3.multiselect("Medical history / condition", all_conds, key="mr_cond", placeholder="All conditions") if all_conds else []
        if not gender_values:
            f1.caption("No usable gender values recorded in patient profiles.")
        if not blood_values:
            f2.caption("No usable blood-group values recorded in patient profiles.")
        if not all_conds:
            f3.caption("No disease/condition values found in patient profiles or linked medical-history records.")

        g1, g2 = st.columns([2, 1], gap="small")
        ages_valid = mf["Age"].dropna()
        if len(ages_valid) and ages_valid.min() < ages_valid.max():
            sel_age = g1.slider("Age range", int(ages_valid.min()), int(ages_valid.max()),
                                (int(ages_valid.min()), int(ages_valid.max())), key="mr_age")
        else:
            sel_age = None
            g1.caption("Age filter is hidden because usable age values are missing or identical.")
        text = g2.text_input("Search all clinical details", key="mr_text",
                             placeholder="Type a value shown in the patient cards or table...")

        fdf = mf.copy()
        if sel_gender:
            selected_gender = {str(v).strip().casefold() for v in sel_gender}
            fdf = fdf[fdf["Gender"].astype(str).str.strip().str.casefold().isin(selected_gender)]
        if sel_blood:
            selected_blood = {str(v).strip().casefold() for v in sel_blood}
            fdf = fdf[fdf["Blood"].astype(str).str.strip().str.casefold().isin(selected_blood)]
        if sel_cond:
            selected_conditions = {str(v).strip().casefold() for v in sel_cond}
            fdf = fdf[fdf["Conditions"].apply(lambda lst: any(str(c).strip().casefold() in selected_conditions for c in lst))]
        # Keep patients whose age is missing when an age range is selected; don't silently discard them.
        if sel_age is not None:
            fdf = fdf[fdf["Age"].isna() | fdf["Age"].between(sel_age[0], sel_age[1], inclusive="both")]
        if text.strip():
            # Search across every useful patient/clinical field, not only name and ID.
            # Convert nulls/numbers/lists safely to text and match without regex.
            searchable_columns = [
                c for c in ["Patient", "PatientID", "Age", "Gender", "Blood", "Conditions", "AgeGroup"]
                if c in fdf.columns
            ]
            search_frame = fdf[searchable_columns].copy()
            for col in searchable_columns:
                if col == "Conditions":
                    search_frame[col] = search_frame[col].apply(
                        lambda v: " ".join(map(str, v)) if isinstance(v, (list, tuple, set)) else str(v or "")
                    )
                else:
                    search_frame[col] = search_frame[col].fillna("").astype(str)
            searchable_text = search_frame.apply(
                lambda row: " ".join(row.values).casefold(), axis=1
            )
            # Every entered word must be present somewhere in that patient's record.
            terms = [part.casefold() for part in text.strip().split() if part]
            matches = searchable_text.apply(lambda record: all(term in record for term in terms))
            fdf = fdf.loc[matches]

        if fdf.empty:
            st.info("No patients match the selected filters. Clear a filter to see data again.")
        else:
            ex_c = fdf.explode("Conditions").rename(columns={"Conditions": "Condition"})
            ex_real = ex_c[ex_c["Condition"] != "None recorded"]
            k1, k2, k3 = st.columns(3)
            k1.metric("PATIENTS MATCHED", f"{len(fdf):,}", f"of {len(mf):,}")
            k2.metric("CONDITIONS", ex_real["Condition"].nunique())
            k3.metric("AVERAGE AGE", f"{fdf['Age'].mean():.1f}" if fdf["Age"].notna().any() else "—")

            cond_counts = ex_real["Condition"].value_counts()
            r1a, r1b = st.columns([1.35, 1], gap="medium")
            with r1a:
                hbar(cond_counts, "MEDICAL HISTORY · PATIENTS PER CONDITION", "#26d9d2", top=12)
            with r1b:
                blood = fdf["Blood"].value_counts()
                render_pie(blood.index, blood.values, "BLOOD GROUP MIX")

            r2a, r2b = st.columns([1.35, 1], gap="medium")
            with r2a:
                gender = fdf["Gender"].value_counts()
                render_pie(gender.index, gender.values, "GENDER MIX")
            with r2b:
                ag = fdf["AgeGroup"].value_counts().reindex(AGE_LABELS + ["Unknown"]).dropna()
                render_bar(ag, "AGE GROUP DISTRIBUTION", "Age group", "Patients", 320)

            top6 = cond_counts.head(6).index
            age_cond = ex_real.copy()
            age_cond["CondTop"] = age_cond["Condition"].where(age_cond["Condition"].isin(top6), "Other")
            top10 = cond_counts.head(10).index
            r3a, r3b = st.columns(2, gap="medium")
            with r3a:
                stacked_bar(age_cond, "AgeGroup", "CondTop", "AGE GROUP × CONDITION",
                            order=AGE_LABELS + ["Unknown"], height=320)
            with r3b:
                heatmap(ex_real[ex_real["Condition"].isin(top10)], "Blood", "Condition", "CONDITION × BLOOD GROUP", 320)



    patient_dialog = None
    if not mf.empty:
        def _overview(pid):
            show_patient(pid, mf)

        if hasattr(st, "dialog"):
            try:
                patient_dialog = st.dialog("Patient overview", width="large")(_overview)
            except TypeError:
                patient_dialog = st.dialog("Patient overview")(_overview)
        req = st.session_state.pop("mr_open_req", None)
        if req:
            if patient_dialog is not None:
                patient_dialog(req)
            else:
                st.session_state["mr_selected"] = req

    tab_cards, tab_table, tab_raw = st.tabs(["▦  Patient cards", "☰  Table view", "▤  Raw collections"])

    with tab_cards:
        if fdf.empty:
            st.info("No patient cards to show for the current selection.")
        else:
            if patient_dialog is None and st.session_state.get("mr_selected"):
                st.markdown('<div class="ptitle">SELECTED PATIENT</div>', unsafe_allow_html=True)
                show_patient(st.session_state["mr_selected"], mf)
                if st.button("✕  Close overview", key="mr_close"):
                    st.session_state["mr_selected"] = None
                    st.rerun()
            labels = [f"{nm} · {pid}" for nm, pid in zip(fdf["Patient"], fdf["PatientID"])]
            p1, p2, p3 = st.columns([2, 1, 1], gap="small")
            p1.selectbox("Open a patient overview", ["— choose a patient —"] + labels, key="mr_pick")
            p2.button("▸  OPEN OVERVIEW", key="mr_pick_open", on_click=request_open_pick)
            size_label = p3.selectbox("Cards per page", ["12", "24", "48", "96", "All"], key="mr_size")
            if size_label == "All":
                st.caption(f"Showing all {len(fdf):,} patients. To open one, pick it above or choose a smaller page size to get an Open button on every card.")
                st.markdown('<div class="pgrid">' + "".join(patient_card(rec) for _, rec in fdf.iterrows()) + "</div>",
                            unsafe_allow_html=True)
            else:
                per_page = int(size_label)
                pages = max(1, -(-len(fdf) // per_page))
                page_no = 1
                if pages > 1:
                    page_no = st.selectbox("Cards page", list(range(1, pages + 1)), key=f"mr_page_{pages}_{per_page}",
                                           format_func=lambda n: f"Page {n} of {pages}")
                chunk = fdf.iloc[(page_no - 1) * per_page: page_no * per_page]
                st.caption(f"Showing {len(chunk)} of {len(fdf):,} patients · press Open on any card for its overview and diagrams")
                for start in range(0, len(chunk), 3):
                    row_cols = st.columns(3, gap="small")
                    for j, (col, (_, rec)) in enumerate(zip(row_cols, chunk.iloc[start:start + 3].iterrows())):
                        with col:
                            st.markdown(patient_card(rec), unsafe_allow_html=True)
                            st.button(f"▸  Open {rec['Patient']}", key=f"open_{page_no}_{start}_{j}",
                                      on_click=request_open, args=(rec["PatientID"],))

    with tab_table:
        if fdf.empty:
            st.info("No patients match the current selection.")
        else:
            show_df(pd.DataFrame({
                "PATIENT ID": fdf["PatientID"], "PATIENT": fdf["Patient"], "AGE": fdf["Age"],
                "GENDER": fdf["Gender"], "BLOOD": fdf["Blood"],
                "MEDICAL HISTORY": fdf["Conditions"].apply(lambda lst: ", ".join(lst))}), height=480)

    with tab_raw:
        raw_labels = ["Patient Profiles", "Medical History", "Disease Catalogue"]
        sources = [(patient_col, patient_collection_name, patient_count), (history_col, history_collection_name, history_count),
                   (disease_col, disease_collection_name, disease_count)]
        raw_tabs = st.tabs(raw_labels)
        for tab, (collection, cname, count) in zip(raw_tabs, sources):
            with tab:
                if collection is None:
                    st.info("This collection was not found in the connected Hospital360 database.")
                elif count == 0:
                    st.info("Collection is connected, but no records are stored yet.")
                else:
                    q = st.text_input("Search records", key=f"medical_search_{cname}")
                    frame = pd.DataFrame(readable_records(load_rows(collection, 1000)))
                    if not frame.empty:
                        frame = frame.fillna("—").astype(str)
                    if q.strip() and not frame.empty:
                        mask = frame.apply(lambda c: c.str.contains(q, case=False, na=False)).any(axis=1)
                        frame = frame[mask]
                    st.caption(f"{len(frame):,} matching record(s) · source: {cname}")
                    show_df(frame, height=380)
    st.caption("All data comes live from the connected MongoDB collections. No sample records are fabricated.")

# ------------------------- APPOINTMENTS -------------------------
elif page == "⌁  Appointments":
    photo_gallery("CONSULTATION & PATIENT SERVICES", [
        ("Doctor consultation", HOSPITAL_PHOTOS["consultation"]),
        ("Hospital outpatient corridor", HOSPITAL_PHOTOS["corridor"]),
    ], columns=2, height=220, note="Illustrative hospital photographs; appointment records below come from PostgreSQL.")
    section("APPOINTMENT COMMAND MODULE", "POSTGRESQL SOURCE • LIVE DATABASE")
    try:
        tables = pg_table_names()
        t_app = choose_name(tables, ["appointment", "appointments"])
        t_pat = choose_name([t for t in tables if "3nf" not in t and "unnormalized" not in t], ["patient", "patients"]) or choose_name(tables, ["patients_3nf"])
        t_doc = choose_name(tables, ["doctor", "doctors"])
        if not (t_app and t_pat and t_doc):
            raise RuntimeError(f"Need appointment, patient and doctor tables. Found: {', '.join(tables) or 'none'}")
        appts = pg_df(f'''SELECT a.appointment_id, p.patient_name, d.doctor_name, d.specialization,
                                 a.appointment_date, a.appointment_time, a.status
                          FROM "{t_app}" a JOIN "{t_pat}" p ON a.patient_id = p.patient_id
                          JOIN "{t_doc}" d ON a.doctor_id = d.doctor_id
                          ORDER BY a.appointment_date, a.appointment_time''')
        a, b, c, d = st.columns(4)
        a.metric("TOTAL APPOINTMENTS", len(appts))
        b.metric("SCHEDULED", int((appts["status"] == "Scheduled").sum()))
        c.metric("COMPLETED", int((appts["status"] == "Completed").sum()))
        d.metric("CANCELLED", int((appts["status"] == "Cancelled").sum()))
        panel_title("APPOINTMENT REGISTER", "Live patient-to-doctor records")
        show_df(appts, height=380)
        panel_title("DAILY APPOINTMENT WORKLOAD", "Appointments grouped by date")
        render_bar(appts.groupby(appts["appointment_date"].astype(str)).size(), "APPOINTMENTS BY DATE", "Date", "Appointments", 300)
        photo_gallery("PATIENT JOURNEY", [
            ("Outpatient services", HOSPITAL_PHOTOS["reception"]),
            ("Patient room", HOSPITAL_PHOTOS["patient_room"]),
        ], columns=2, height=190)
    except Exception as e:
        st.error(f"Appointments could not be loaded: {e}")

elif page == "♙  Doctors":
    photo_gallery("MEDICAL TEAM & CLINICAL CARE", [
        ("Medical team", HOSPITAL_PHOTOS["medical_team"]),
        ("Doctor portrait", HOSPITAL_PHOTOS["doctor_portrait"]),
        ("Clinical care", HOSPITAL_PHOTOS["nurse"]),
    ], columns=3, height=210, note="Illustrative care-team photographs; the doctor directory below is loaded from PostgreSQL.")
    section("DOCTOR DIRECTORY & RESOURCE PLANNING", "POSTGRESQL SOURCE • LIVE DATABASE")
    try:
        tables = pg_table_names()
        t_app = choose_name(tables, ["appointment", "appointments"])
        t_doc = choose_name(tables, ["doctor", "doctors"])
        if not (t_app and t_doc):
            raise RuntimeError(f"Need doctor and appointment tables. Found: {', '.join(tables) or 'none'}")
        docs = pg_df(f'''SELECT d.doctor_id, d.doctor_name, d.specialization, COUNT(a.appointment_id) AS total_appointments
                         FROM "{t_doc}" d LEFT JOIN "{t_app}" a ON d.doctor_id = a.doctor_id
                         GROUP BY d.doctor_id, d.doctor_name, d.specialization ORDER BY d.doctor_id''')
        a, b, c = st.columns(3)
        a.metric("REGISTERED DOCTORS", len(docs))
        b.metric("SPECIALIZATIONS", docs["specialization"].nunique())
        c.metric("TOTAL APPOINTMENTS", int(docs["total_appointments"].sum()))
        panel_title("MEDICAL STAFF REGISTER", "Live doctor information from PostgreSQL")
        show_df(docs, height=330)
        panel_title("DOCTOR-WISE WORKLOAD", "Appointments assigned to each doctor")
        render_bar(docs.set_index("doctor_name")["total_appointments"], "DOCTOR APPOINTMENT LOAD", "Doctor", "Appointments", 300)
        photo_gallery("CARE TEAM IN ACTION", [
            ("Clinical laboratory", HOSPITAL_PHOTOS["lab"]),
            ("Radiology services", HOSPITAL_PHOTOS["radiology"]),
        ], columns=2, height=190)
    except Exception as e:
        st.error(f"Doctors could not be loaded: {e}")

# ------------------------- BILLING & PAYMENTS -------------------------
elif page == "▣  Billing & Payments":
    visual_banner("billing", "Patient Billing & Payments", "Live billing records from PostgreSQL · no sample invoices or amounts")
    photo_gallery("BILLING SUPPORT & DIAGNOSTIC DOCUMENTATION", [
        ("Diagnostic reporting workstation", HOSPITAL_PHOTOS["diagnostics"]),
        ("CT imaging services", HOSPITAL_PHOTOS["ct"]),
    ], columns=2, height=225, note="Illustrative healthcare service photos; billing amounts and payment statuses below are read only from PostgreSQL.")
    section("BILLING & PAYMENT MANAGEMENT", "POSTGRESQL SOURCE • ACTUAL TABLES ONLY")
    try:
        tables = pg_table_names()
        billing_tables = [t for t in tables if any(x in norm(t) for x in ("billing", "bill", "invoice", "payment"))]
        if not billing_tables:
            st.info("No billing, invoice or payment table was found in the connected PostgreSQL database. No sample billing data is displayed.")
        else:
            selected_table = st.selectbox("Billing source table", billing_tables, key="billing_source_table")
            quoted_table = '"' + selected_table.replace('"', '""') + '"'
            billing_df = pg_df(f"SELECT * FROM {quoted_table} LIMIT 2000")
            if billing_df.empty:
                st.info(f"The table {selected_table} exists but currently contains no billing records.")
            else:
                # Remove contact-number fields from every visible billing view.
                billing_df = billing_df[[c for c in billing_df.columns if not hidden_field(c)]]
                norm_cols = {norm(c): c for c in billing_df.columns}
                amount_col = next((norm_cols[norm(k)] for k in ["amount", "total_amount", "bill_amount", "total", "charges", "paid_amount"] if norm(k) in norm_cols), None)
                status_col = next((norm_cols[norm(k)] for k in ["payment_status", "status", "payment_state"] if norm(k) in norm_cols), None)
                date_col = next((norm_cols[norm(k)] for k in ["bill_date", "billing_date", "payment_date", "invoice_date", "created_at"] if norm(k) in norm_cols), None)
                id_col = next((norm_cols[norm(k)] for k in ["billing_id", "bill_id", "invoice_id", "payment_id"] if norm(k) in norm_cols), None)
                total_amount = pd.to_numeric(billing_df[amount_col], errors="coerce").sum() if amount_col else None
                paid_count = int(billing_df[status_col].astype(str).str.casefold().isin(["paid", "completed", "success", "successful"]).sum()) if status_col else None
                unpaid_count = int(billing_df[status_col].astype(str).str.casefold().isin(["pending", "unpaid", "due", "failed"]).sum()) if status_col else None
                metrics = st.columns(4)
                metrics[0].metric("BILLING RECORDS", f"{len(billing_df):,}")
                metrics[1].metric("TOTAL AMOUNT", f"{total_amount:,.2f}" if total_amount is not None else "Not recorded")
                metrics[2].metric("PAID", f"{paid_count:,}" if paid_count is not None else "Status unavailable")
                metrics[3].metric("PENDING / UNPAID", f"{unpaid_count:,}" if unpaid_count is not None else "Status unavailable")
                if status_col:
                    st.markdown('<div class="ptitle">PAYMENT STATUS DISTRIBUTION</div>', unsafe_allow_html=True)
                    render_pie(billing_df[status_col].fillna("Not recorded").astype(str).value_counts().index,
                               billing_df[status_col].fillna("Not recorded").astype(str).value_counts().values,
                               "PAYMENT STATUS MIX", 280)
                if date_col and amount_col:
                    trend = billing_df[[date_col, amount_col]].copy()
                    trend[date_col] = pd.to_datetime(trend[date_col], errors="coerce")
                    trend[amount_col] = pd.to_numeric(trend[amount_col], errors="coerce")
                    trend = trend.dropna()
                    if not trend.empty:
                        daily = trend.groupby(trend[date_col].dt.date)[amount_col].sum()
                        render_bar(daily, "BILLING AMOUNT BY DATE", "Billing date", "Amount", 300)
                panel_title("BILLING REGISTER", f"Actual rows from PostgreSQL table · {selected_table}")
                show_df(billing_df, height=430)
                if id_col:
                    st.caption(f"Billing identifier detected: {id_col}. Patient linkage is shown only when the source table contains a matching patient reference.")
    except Exception:
        st.info("Billing data is currently unavailable. Check the PostgreSQL connection and billing table structure.")

# ------------------------- ANALYTICS -------------------------
elif page == "▤  Analytics & Reports":
    photo_gallery("MEDICAL REPORTING & DIAGNOSTIC IMAGING", [
        ("Diagnostic workstation", HOSPITAL_PHOTOS["diagnostics"]),
        ("Imaging department", HOSPITAL_PHOTOS["medical_scan"]),
        ("Chest X-ray reference", CLINICAL_REFERENCE_PHOTOS[0][1]),
        ("MRI reference", CLINICAL_REFERENCE_PHOTOS[1][1]),
    ], columns=2, height=225, note="Reference images are educational visuals, not patient-specific medical reports or diagnostic interpretations.")
    section("HOSPITAL ANALYTICS & REPORTING STUDIO", "PATIENT DEMOGRAPHICS • DISEASE CATALOGUE • REPORTING")
    if patients:
        ages, buckets = age_buckets(patients)
        genders = pd.Series([str(value(p, ["gender", "sex"], "Unknown")) for p in patients]).value_counts()
        l, m, r = st.columns(3)
        l.metric("PROFILES ANALYSED", len(patients))
        m.metric("AGE VALUES FOUND", len(ages))
        r.metric("GENDER CATEGORIES", len(genders))
        c1, c2 = st.columns(2, gap="small")
        with c1:
            panel_title("AGE COHORT ANALYSIS", "Patient distribution by age group")
            if buckets is not None:
                render_bar(buckets, "AGE GROUP DISTRIBUTION", "Age group", "Patients", 320)
            else:
                st.info("Age values are unavailable.")
        with c2:
            panel_title("GENDER DISTRIBUTION", "Based on recorded profile values")
            render_pie(genders.index, genders.values, "PATIENT GENDER MIX", 320)
        panel_title("PATIENT DATA QUALITY", "Field availability across loaded profiles")
        quality = {f: sum(1 for p in patients if value(p, aliases, None) is not None)
                   for f, aliases in [("Patient ID", ["patient_id", "patientid", "id"]),
                                      ("Patient name", ["patient_name", "name", "full_name"]),
                                      ("Age", ["age", "patient_age"]),
                                      ("Gender", ["gender", "sex"]),
                                      ("Blood group", ["blood_group", "bloodgroup", "blood_type"])]}
        render_bar(pd.Series(quality), "PATIENT DATA COMPLETENESS", "Profile field", "Filled records", 280)
    else:
        st.warning("Analytics need patient records. Check Database Operations for the MongoDB collections detected.")

# ------------------------- SLOW QUERIES -------------------------
elif page == "⌁  Slow Queries":
    section("SLOW QUERY ANALYZER", "POSTGRESQL • LIVE QUERY STATISTICS")
    st.caption("Live PostgreSQL activity and table statistics are available independently of pg_stat_statements.")
    conn = None
    try:
        conn = pg_connect()
        cur = conn.cursor()
        cur.execute("SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname='pg_stat_statements')")
        installed = bool(cur.fetchone()[0])
        cur.execute("SELECT EXISTS (SELECT 1 FROM pg_available_extensions WHERE name='pg_stat_statements')")
        available = bool(cur.fetchone()[0])
        cur.execute("SHOW shared_preload_libraries")
        preload_items = [x.strip() for x in (cur.fetchone()[0] or "").split(",") if x.strip()]
        preloaded = any(x == "pg_stat_statements" for x in preload_items)

        # A dashboard action can create the extension only after the server library is preloaded.
        if preloaded and available and not installed:
            if st.button("ENABLE QUERY HISTORY", key="enable_pg_stat_statements"):
                try:
                    cur.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
                    conn.commit()
                    installed = True
                    st.success("pg_stat_statements extension enabled for this database.")
                except Exception:
                    conn.rollback()
                    st.info("The extension could not be created with the current database permissions. Connect as a PostgreSQL administrator and retry.")

        cur.execute("""SELECT count(*), count(*) FILTER (WHERE state = 'active'), count(*) FILTER (WHERE state = 'idle')
                       FROM pg_stat_activity WHERE datname = current_database()""")
        total_c, active_c, idle_c = cur.fetchone()

        stat_rows = None
        stats_message = None
        if installed and preloaded:
            try:
                cur.execute("""SELECT left(query, 200), calls, round(total_exec_time::numeric, 2),
                                      round(mean_exec_time::numeric, 2), rows
                               FROM pg_stat_statements
                               WHERE query NOT ILIKE '%pg_stat_statements%'
                               ORDER BY mean_exec_time DESC LIMIT 20""")
                stat_rows = cur.fetchall()
            except Exception:
                conn.rollback()
                stats_message = "Query history is installed but PostgreSQL could not read its statistics right now."
        elif not preloaded:
            stats_message = "Query history needs a one-time PostgreSQL configuration change and service restart."
        elif not installed:
            stats_message = "The library is loaded. Select ENABLE QUERY HISTORY to create the database extension."

        k1, k2, k3, k4 = st.columns(4, gap="small")
        k1.metric("CONNECTIONS", f"{total_c}", "to this database right now")
        k2.metric("ACTIVE NOW", f"{active_c}", "statements running at this moment")
        k3.metric("IDLE", f"{idle_c}", "connections waiting")
        k4.metric("QUERY HISTORY", "AVAILABLE" if stat_rows is not None else "OPTIONAL", "statistics extension")

        if stat_rows:
            df = pd.DataFrame(stat_rows, columns=["QUERY", "CALLS", "TOTAL TIME (MS)", "AVG TIME (MS)", "ROWS"])
            a, b, c = st.columns(3)
            a.metric("QUERIES ANALYSED", len(df))
            b.metric("TOTAL CALLS", f"{int(df['CALLS'].sum()):,}")
            c.metric("SLOWEST AVG (MS)", f"{float(df['AVG TIME (MS)'].max()):.2f}")
            show_df(df, height=430)
            render_bar(pd.Series(df["AVG TIME (MS)"].astype(float).values,
                                 index=[f"Q{i + 1}" for i in range(len(df))]),
                       "SLOWEST QUERIES BY AVERAGE DURATION", "Query rank", "Average ms", 300)
        elif stat_rows is not None:
            st.info("pg_stat_statements is enabled but has not collected statements yet. Run normal application queries, then refresh.")
        else:
            st.caption("Optional query-history extension is not active. Live connections, running statements and table activity are still monitored below.")

        panel_title("RUNNING RIGHT NOW", "Statements executing at this moment")
        cur.execute("""SELECT pid, usename, state,
                              round(EXTRACT(EPOCH FROM (now() - query_start))::numeric * 1000, 2),
                              wait_event_type, wait_event, left(query, 260)
                       FROM pg_stat_activity
                       WHERE datname = current_database() AND state = 'active' AND pid <> pg_backend_pid()
                       ORDER BY now() - query_start DESC LIMIT 25""")
        active_rows = cur.fetchall()
        if active_rows:
            adf = pd.DataFrame(active_rows, columns=["PID", "USER", "STATE", "ELAPSED MS", "WAIT TYPE", "WAIT EVENT", "RUNNING STATEMENT"])
            show_df(adf, height=260)
            render_bar(pd.Series(adf["ELAPSED MS"].astype(float).values, index=adf["PID"].astype(str)),
                       "CURRENTLY RUNNING QUERY DURATION", "Backend PID", "Elapsed ms", 260)
        else:
            st.success("No statement is running at this moment.")

        panel_title("TABLE ACTIVITY", "Reads and writes since PostgreSQL statistics were last reset")
        cur.execute("""SELECT relname, COALESCE(seq_scan, 0), COALESCE(idx_scan, 0), COALESCE(seq_tup_read, 0),
                              COALESCE(idx_tup_fetch, 0), COALESCE(n_tup_ins, 0), COALESCE(n_tup_upd, 0),
                              COALESCE(n_tup_del, 0), COALESCE(n_live_tup, 0)
                       FROM pg_stat_user_tables
                       ORDER BY COALESCE(seq_tup_read, 0) + COALESCE(idx_tup_fetch, 0) DESC LIMIT 15""")
        trows = cur.fetchall()
        if trows:
            tdf = pd.DataFrame(trows, columns=["TABLE", "SEQ SCANS", "INDEX SCANS", "ROWS READ (SEQ)", "ROWS READ (INDEX)",
                                               "INSERTS", "UPDATES", "DELETES", "LIVE ROWS"])
            show_df(tdf, height=300)
            render_bar(pd.Series((tdf["ROWS READ (SEQ)"] + tdf["ROWS READ (INDEX)"]).astype(float).values,
                                 index=tdf["TABLE"]), "ROWS READ PER TABLE", "Table", "Rows read", 300)
        else:
            st.info("No table activity has been recorded yet.")
        cur.close()
    except Exception:
        st.info("Live PostgreSQL monitoring is temporarily unavailable. Other dashboard modules remain available.")
    finally:
        if conn:
            conn.close()

# ------------------------- SHARD BALANCE -------------------------
elif page == "⚖  Shard Balance":
    section("MONGODB SHARD DOCUMENT IMBALANCE DIAGNOSTICS", "MONGOS ROUTER • REAL OWNED DOCUMENT COUNTS • READ-ONLY")
    snap = cluster_snapshot()
    if not snap["ok"]:
        st.error(f"MONGOS ROUTER OFFLINE · nothing answers at {MONGOS_URI}. No cluster numbers are assumed. {snap['error'] or ''}")
        direct = collect_shard_counts()
        st.caption("Read-only direct counts from the configured shard replica sets. This is not the routed cluster view.")
        show_df(direct.rename(columns={"STATE": "STATUS"}))
    else:
        shards = snap["shards"]
        ids = [x.get("_id") for x in shards]
        st.success(f"MONGOS ONLINE · MongoDB {snap['version'] or 'version unknown'} · {len(shards)} SHARD(S) REGISTERED")
        if snap["notes"]:
            st.caption("Could not read: " + "; ".join(snap["notes"]))

        health, members_txt = {}, {}
        for x in shards:
            rs, _, hosts = str(x.get("host", "")).partition("/")
            host_list = [h for h in hosts.split(",") if h]
            r = read_mongo_replica(rs or str(x.get("_id")), host_list, str(x.get("_id")))
            health[x.get("_id")] = ("HEALTHY" if r["healthy"] else "DEGRADED" if r["connected"]
                                    else "UNVERIFIED (members not reachable from this PC)" if r["unverified"]
                                    else "NOT INITIATED" if r["reachable"] else "UNREACHABLE")
            members_txt[x.get("_id")] = ", ".join(host_list)

        sharded_names = [c["_id"] for c in snap["collections"]]
        scoped = [n for n in sharded_names if n.startswith(SHARDED_DB + ".")] or sharded_names
        cluster_total = sum(c["CLUSTER"] for c in snap["counts"])
        bal = snap["balancer"] or {}
        if bal:
            bal_text = "DISABLED" if str(bal.get("mode")) == "off" else "ENABLED"
            bal_foot = f"mode {bal.get('mode')} · {bal.get('numBalancerRounds', 0)} rounds so far"
        else:
            bal_text, bal_foot = "UNKNOWN", "balancer state could not be read"

        sel_ns = None
        if scoped:
            default = next((i for i, n in enumerate(scoped) if "patient" in norm(n)), 0)
            sel_ns = st.selectbox("Sharded collection to analyse", scoped, index=default, key="shard_ns")

        totals = pd.Series({i: 0 for i in ids}, dtype="int64")
        orphans = {}
        chunks = {i: 0 for i in ids}
        if sel_ns:
            for row in snap["dist"]:
                if row["NAMESPACE"] == sel_ns:
                    totals[row["SHARD"]] = int(totals.get(row["SHARD"], 0)) + row["OWNED"]
                    orphans[row["SHARD"]] = row["ORPHANED"]
            for k, v in snap["chunks"].get(sel_ns, {}).items():
                chunks[k] = v
        total_docs = int(totals.sum())
        shares = {k: (v / total_docs * 100 if total_docs else 0.0) for k, v in totals.items()}
        spread = (max(shares.values()) - min(shares.values())) if len(shares) > 1 else 0.0
        verdict = "NO DATA" if not total_docs else ("BALANCED" if spread <= 10 else "IMBALANCED")

        c1, c2, c3, c4 = st.columns(4, gap="small")
        with c1:
            kpi_card("CLUSTER DOCUMENTS", f"{cluster_total:,}" if snap["counts"] else "—",
                     f"all collections in {SHARDED_DB} via mongos" if snap["counts"] else f"{SHARDED_DB} not readable via mongos")
        with c2:
            kpi_card("SHARDS REGISTERED", f"{len(shards)}", " · ".join(f"{x.get('_id')}: state {x.get('state')}" for x in shards) or "none")
        with c3:
            kpi_card("BALANCER", bal_text, bal_foot)
        with c4:
            kpi_card("BALANCE", verdict, f"spread {spread:.1f} points in {sel_ns}" if total_docs else "selected collection is empty or unreadable")

        panel_title("REGISTERED SHARDS", "As registered in the cluster, with replica-set status verified directly on the members")
        show_df(pd.DataFrame([{"SHARD ID": x.get("_id"), "MEMBERS": members_txt.get(x.get("_id"), ""),
                               "REGISTERED STATE": "ACTIVE (1)" if x.get("state") == 1 else str(x.get("state")),
                               "REPLICA SET STATUS": health.get(x.get("_id"), "UNKNOWN")} for x in shards]))

        if snap["collections"]:
            panel_title("SHARDED COLLECTIONS", "Shard key and chunk placement from the config database")
            show_df(pd.DataFrame([{"NAMESPACE": c["_id"],
                                   "SHARD KEY": ", ".join(f"{k}: {v}" for k, v in (c.get("key") or {}).items()),
                                   "CHUNKS PER SHARD": " · ".join(f"{k}: {v}" for k, v in snap["chunks"].get(c["_id"], {}).items()) or "—",
                                   "UNIQUE": "YES" if c.get("unique") else "NO"} for c in snap["collections"]]))
        else:
            st.info("No sharded collections are registered in this cluster yet.")

        if sel_ns:
            panel_title("SHARD DOCUMENT TABLE", f"Documents owned by each shard in {sel_ns}")
            show_df(pd.DataFrame([{"SHARD ID": k, "DOCUMENTS": int(v), "SHARE %": round(shares[k], 1),
                                   "ORPHANED": "—" if orphans.get(k) is None else orphans.get(k, 0),
                                   "CHUNKS": chunks.get(k, 0), "STATUS": health.get(k, "UNKNOWN")}
                                  for k, v in totals.items()]))
            if total_docs:
                d1, d2 = st.columns([1.2, 1], gap="medium")
                with d1:
                    render_bar(totals, "DOCUMENT DISTRIBUTION ACROSS SHARDS", "Shard", "Documents", 320)
                with d2:
                    render_pie(list(chunks.keys()), list(chunks.values()), "CHUNK COUNTS PER SHARD", 320)
                empty = [k for k, v in totals.items() if v == 0]
                if empty:
                    key_txt = ", ".join(next((c.get("key") for c in snap["collections"] if c["_id"] == sel_ns), {}) or {}) or "shard key"
                    st.warning(f"{', '.join(map(str, empty))} hold none of the {total_docs:,} documents in {sel_ns}. "
                               f"The collection has {sum(chunks.values())} chunk(s) and one chunk cannot be balanced. "
                               f"Split at a {key_txt} value inside your data range and move one chunk to the empty shard.")
                    if key_txt == "patient_id":
                        ids_num = pd.to_numeric(pd.Series([value(p, ["patient_id", "id"], None) for p in patients]),
                                                errors="coerce").dropna()
                        if len(ids_num) >= 2:
                            split_at = int(ids_num.median())
                            mport = MONGOS_URI.rstrip("/").rsplit(":", 1)[-1]
                            with st.expander("OR RUN THE SAME STEPS MANUALLY IN POWERSHELL"):
                                st.caption(f"Split point = median of your real patient_id values ({int(ids_num.min())} to {int(ids_num.max())}).")
                                st.code("mongosh --port %s --eval 'sh.splitAt(\"%s\", { patient_id: %d })'" % (mport, sel_ns, split_at), language="powershell")
                                st.code("mongosh --port %s --eval 'sh.moveChunk(\"%s\", { patient_id: %d }, \"%s\")'" % (mport, sel_ns, split_at, empty[0]), language="powershell")
                            st.markdown("**DISTRIBUTE DATA ACROSS SHARDS**")
                            st.caption(f"Splits the collection at patient_id {split_at} and migrates the upper chunk to {empty[0]}. "
                                       "No document is deleted or rewritten; MongoDB copies the chunk and then removes its own migrated copy. "
                                       "Your source database on 27017 is never touched.")
                            ok_dist = st.checkbox(f"I confirm: move one chunk of {sel_ns} to {empty[0]}", key="dist_confirm")
                            if st.button("⇄  DISTRIBUTE DATA NOW", key="distribute", disabled=not ok_dist):
                                router = None
                                try:
                                    router = MongoClient(MONGOS_URI, serverSelectionTimeoutMS=4000)
                                    try:
                                        router.admin.command("split", sel_ns, middle={"patient_id": split_at})
                                        st.success(f"Split done at patient_id {split_at}.")
                                    except Exception as exc:
                                        if "already" in str(exc).lower() or "boundary" in str(exc).lower():
                                            st.info("A chunk boundary already exists at this value, so no new split was needed.")
                                        else:
                                            raise
                                    router.admin.command("moveChunk", sel_ns, find={"patient_id": split_at}, to=empty[0])
                                    st.success(f"Chunk moved to {empty[0]}. Refreshing to show the real distribution.")
                                    st.rerun()
                                except Exception as exc:
                                    st.error("Distribution could not complete: " + str(exc).splitlines()[0][:300]
                                             + ". Nothing was deleted. Check that the balancer is not stopped and retry.")
                                finally:
                                    if router:
                                        router.close()
                if any((v or 0) > 0 for v in orphans.values()):
                    st.info("Orphaned documents are leftovers of a chunk migration. The counts above exclude them.")
            else:
                st.info("The selected collection reports no documents, so the charts are hidden instead of showing zeros.")

        panel_title("COLLECTION COUNT VERIFICATION", f"Source database (27017) against {SHARDED_DB} read through mongos")
        if snap["counts"]:
            ver = []
            for c in snap["counts"]:
                src_name = choose_name(collection_names, [c["COLLECTION"]])
                src_n = safe_count(db[src_name]) if (db is not None and src_name) else None
                ver.append({"COLLECTION": c["COLLECTION"], "SOURCE (27017)": "—" if src_n is None else src_n,
                            "CLUSTER (mongos)": c["CLUSTER"], "SHARDED": "YES" if c["SHARDED"] else "NO",
                            "CHECK": "NO SOURCE" if src_n is None else ("MATCH" if src_n == c["CLUSTER"] else "DIFFERENT")})
            show_df(pd.DataFrame(ver))
        else:
            st.info(f"No collections could be read from {SHARDED_DB} through mongos.")

# ------------------------- INDEX ADVISOR -------------------------
elif page == "✦  Index Advisor":
    section("POSTGRESQL INDEX ADVISOR", "TABLE SCAN TELEMETRY • INDEX USAGE • CANDIDATE REVIEW")
    st.caption("Evidence-based candidates from PostgreSQL statistics. The plan checker at the bottom lets you confirm any suspicion yourself.")
    try:
        conn = pg_connect()
        cur = conn.cursor()
        tables = pg_table_names()
        cur.execute("""SELECT schemaname, relname, seq_scan, seq_tup_read, COALESCE(idx_scan, 0), n_live_tup
                       FROM pg_stat_user_tables ORDER BY seq_tup_read DESC LIMIT 25""")
        rows = cur.fetchall()
        schema_of, live_of = {}, {}
        if rows:
            df = pd.DataFrame(rows, columns=["SCHEMA", "TABLE", "SEQ SCANS", "ROWS READ BY SEQ SCAN", "INDEX SCANS", "LIVE ROWS"])
            schema_of = dict(zip(df["TABLE"], df["SCHEMA"]))
            live_of = dict(zip(df["TABLE"], df["LIVE ROWS"]))
            show_df(df, height=350)
            cand = df[(df["SEQ SCANS"] >= 10) & (df["ROWS READ BY SEQ SCAN"] >= 1000)].copy()
            st.subheader("INDEX REVIEW CANDIDATES")
            if len(cand):
                cand["AVG ROWS / SCAN"] = (cand["ROWS READ BY SEQ SCAN"] / cand["SEQ SCANS"]).round(0)
                cand["VERDICT"] = ["SMALL TABLE · sequential scan is normal" if n <= 2000 else "LARGER TABLE · review with the plan checker"
                                   for n in cand["LIVE ROWS"]]
                show_df(cand[["SCHEMA", "TABLE", "SEQ SCANS", "ROWS READ BY SEQ SCAN", "AVG ROWS / SCAN", "INDEX SCANS", "LIVE ROWS", "VERDICT"]])
            else:
                st.success("No table is scanned often enough to be a candidate with the current thresholds.")
        else:
            st.info("No user-table statistics are available yet.")

        cur.execute("""SELECT schemaname, relname, indexrelname, idx_scan, idx_tup_read
                       FROM pg_stat_user_indexes ORDER BY idx_scan ASC LIMIT 30""")
        idx = cur.fetchall()
        st.subheader("EXISTING INDEX USAGE")
        if idx:
            show_df(pd.DataFrame(idx, columns=["SCHEMA", "TABLE", "INDEX", "INDEX SCANS", "TUPLES READ"]), height=300)
        else:
            st.info("No user indexes found.")

        # ---------------- REAL INDEX CREATION ----------------
        st.markdown("---")
        st.subheader("CREATE A REAL POSTGRESQL INDEX")
        st.caption("Select an existing table and column. The index is created in the connected Hospital360 database.")
        cur.execute("""SELECT table_schema, table_name
                       FROM information_schema.tables
                       WHERE table_type = 'BASE TABLE'
                         AND table_schema NOT IN ('pg_catalog', 'information_schema')
                       ORDER BY table_schema, table_name""")
        index_tables = cur.fetchall()
        if index_tables:
            index_labels = [f"{schema}.{table}" for schema, table in index_tables]
            selected_index_label = st.selectbox("Table to index", index_labels, key="real_idx_table")
            selected_index_schema, selected_index_table = index_tables[index_labels.index(selected_index_label)]
            cur.execute("""SELECT column_name FROM information_schema.columns
                           WHERE table_schema = %s AND table_name = %s
                           ORDER BY ordinal_position""",
                        (selected_index_schema, selected_index_table))
            index_columns = [row[0] for row in cur.fetchall()]
            if index_columns:
                selected_index_column = st.selectbox("Column to index", index_columns, key="real_idx_column")
                st.caption("B-tree is suitable for equality lookups, range filters and sorting. Prefer columns actually used in WHERE or JOIN conditions.")
                if st.button("⚡ CREATE INDEX NOW", key="create_hospital360_index", use_container_width=True):
                    quote_ident = lambda value: '"' + str(value).replace('"', '""') + '"'
                    import hashlib
                    digest = hashlib.md5(
                        f"{selected_index_schema}.{selected_index_table}.{selected_index_column}".encode("utf-8")
                    ).hexdigest()[:8]
                    new_index_name = f"idx_{selected_index_table}_{selected_index_column}_{digest}"[:60]
                    create_index_sql = (
                        f"CREATE INDEX IF NOT EXISTS {quote_ident(new_index_name)} ON "
                        f"{quote_ident(selected_index_schema)}.{quote_ident(selected_index_table)} "
                        f"({quote_ident(selected_index_column)})"
                    )
                    try:
                        cur.execute(create_index_sql)
                        conn.commit()
                        st.success(f"Index created or already exists: {new_index_name}")
                        st.info(f"Indexed column: {selected_index_schema}.{selected_index_table}.{selected_index_column}")
                        st.rerun()
                    except Exception as index_error:
                        conn.rollback()
                        st.error("Index creation failed: " + str(index_error).splitlines()[0])
            else:
                st.warning("No columns were found for the selected table.")
        else:
            st.warning("No application tables were found in this PostgreSQL database.")

        st.subheader("PATIENT ID QUERY ANALYSIS")
        st.caption("Enter a real patient ID number. The dashboard checks the matching PostgreSQL patient table and displays the actual query plan and match count.")
        patient_table = next((t for t in tables if norm(t) in ("patient", "patients", "patients3nf", "patient3nf")), None)
        if patient_table:
            patient_schema = schema_of.get(patient_table, "public")
            cur.execute("SELECT column_name, data_type FROM information_schema.columns WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position",
                        (patient_schema, patient_table))
            pcols = cur.fetchall()
            pid_info = next(((nm, typ) for nm, typ in pcols if norm(nm) in ("patientid", "patientno", "patientnumber", "id")), None)
            if pid_info:
                pid_col, pid_type = pid_info
                patient_number = st.text_input("Enter patient ID number", key="patient_query_number", placeholder="For example: 1004")
                if st.button("ANALYZE THIS PATIENT ID", key="patient_id_analyze"):
                    if not patient_number.strip():
                        st.warning("Enter a patient ID number first.")
                    else:
                        pc = None
                        try:
                            pc = pg_connect()
                            pc.set_session(readonly=True)
                            pcur = pc.cursor()
                            pcur.execute("SET LOCAL statement_timeout = 5000")
                            quoted = lambda nm: '"' + str(nm).replace('"', '""') + '"'
                            param = patient_number.strip()
                            if pid_type in ("smallint", "integer", "bigint"):
                                param = int(param)
                            elif pid_type in ("numeric", "decimal", "real", "double precision"):
                                param = float(param)
                            sql = f"SELECT * FROM {quoted(patient_schema)}.{quoted(patient_table)} WHERE {quoted(pid_col)} = %s"
                            pcur.execute("EXPLAIN (ANALYZE, BUFFERS) " + sql, (param,))
                            plan_text = "\n".join(row[0] for row in pcur.fetchall())
                            pcur.execute(f"SELECT COUNT(*) FROM {quoted(patient_schema)}.{quoted(patient_table)} WHERE {quoted(pid_col)} = %s", (param,))
                            matched_count = int(pcur.fetchone()[0])
                            pc.rollback()
                            plan_kind = ("Index scan" if ("Index Scan" in plan_text or "Index Only Scan" in plan_text)
                                         else "Bitmap scan" if "Bitmap" in plan_text
                                         else "Sequential scan" if "Seq Scan" in plan_text else "Other")
                            tm = re.search(r"Execution Time: ([\d.]+) ms", plan_text)
                            a1, a2, a3 = st.columns(3)
                            a1.metric("PATIENT ID", patient_number.strip())
                            a2.metric("MATCHING ROWS", f"{matched_count:,}")
                            a3.metric("QUERY PLAN", plan_kind)
                            st.caption(f"Execution time: {tm.group(1) + ' ms' if tm else 'not reported'} · table: {patient_table} · column: {pid_col}")
                            st.code(plan_text, language="text")
                        except Exception:
                            if pc:
                                try: pc.rollback()
                                except Exception: pass
                            st.info("Patient ID analysis could not run. Check that the entered ID matches the column's data type and that PostgreSQL is online.")
                        finally:
                            if pc:
                                pc.close()
            else:
                st.info("No patient ID column was detected in the selected patient table.")
        else:
            st.info("No PostgreSQL patient table was detected for patient-ID analysis.")

        st.subheader("GENERAL QUERY PLAN CHECKER")
        with st.expander("What is EXPLAIN ANALYZE?"):
            st.markdown("**EXPLAIN** shows how PostgreSQL plans to run a query. **EXPLAIN ANALYZE** also runs it and reports the real time. "
                        "The key words in the answer: **Seq Scan** means it read the whole table; **Index Scan** means it jumped straight "
                        "to the matching rows. On a small table a Seq Scan is perfectly fine. This checker only runs a read-only SELECT "
                        "and stops after 5 seconds.")
        names = list(schema_of.keys())
        if names:
            q1, q2, q3 = st.columns([1.2, 1.2, 1], gap="small")
            t_sel = q1.selectbox("Table", names, key="plan_table")
            cur.execute("SELECT column_name FROM information_schema.columns WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
                        (schema_of[t_sel], t_sel))
            col_names = [r[0] for r in cur.fetchall()]
            if col_names:
                c_sel = q2.selectbox("Column used in WHERE", col_names, key="plan_col")
                v_in = q3.text_input("Value to look for", key="plan_val", placeholder="for example 1250")
                if st.button("▶  RUN EXPLAIN ANALYZE", key="plan_go"):
                    if not v_in.strip():
                        st.warning("Type a value to look for first.")
                    else:
                        pc = None
                        try:
                            pc = pg_connect()
                            pc.set_session(readonly=True)
                            pcur = pc.cursor()
                            pcur.execute("SET LOCAL statement_timeout = 5000")
                            quoted = lambda nm: '"' + str(nm).replace('"', '""') + '"'
                            pcur.execute("EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM " + quoted(schema_of[t_sel]) + "." + quoted(t_sel)
                                         + " WHERE " + quoted(c_sel) + " = %s", (v_in.strip(),))
                            plan = [r[0] for r in pcur.fetchall()]
                            pc.rollback()
                            plan_text = "\n".join(plan)
                            kind = ("Index scan" if ("Index Scan" in plan_text or "Index Only Scan" in plan_text)
                                    else "Bitmap scan" if "Bitmap" in plan_text
                                    else "Sequential scan" if "Seq Scan" in plan_text else "Other")
                            m = re.search(r"Execution Time: ([\d.]+) ms", plan_text)
                            r1, r2, r3 = st.columns(3)
                            r1.metric("PLAN TYPE", kind)
                            r2.metric("EXECUTION TIME", f"{m.group(1)} ms" if m else "—")
                            r3.metric("TABLE ROWS", f"{int(live_of.get(t_sel, 0)):,}")
                            if kind == "Sequential scan" and int(live_of.get(t_sel, 0)) <= 2000:
                                insight_row("ok", "Sequential scan on a small table is normal", "No index is needed for this lookup.")
                            elif kind == "Sequential scan":
                                insight_row("warn", "Whole table was read", "On a table this size an index on this column may help. Test it on a copy first.")
                            else:
                                insight_row("ok", f"{kind} used", "PostgreSQL found a faster path than reading the whole table.")
                            st.code(plan_text, language="text")
                        except Exception as exc:
                            st.error("The plan could not be produced: " + str(exc).splitlines()[0])
                        finally:
                            if pc:
                                pc.close()
        cur.close()
        conn.close()
    except Exception as e:
        st.error("Index statistics unavailable: " + str(e))

# ------------------------- REPLICATION HEALTH -------------------------
elif page == "◉  Replication Health":
    section("POSTGRESQL REPLICATION HEALTH", "LIVE DOCKER SUBSCRIBERS • AUTO-REFRESH EVERY 3s")
    if st.button("RESET TREND HISTORY", key="reset_hist"):
        st.session_state["pg_repl_hist"] = []
        st.session_state["mongo_repl_hist"] = []
    pg_replication_live()
    st.markdown("---")
    section("MONGODB REPLICATION MONITORING", "LIVE REPLICA-SET HEALTH • PRIMARY / SECONDARY • NODE LAG")
    mongo_replication_live()

# ------------------------- DATABASE OPERATIONS -------------------------
elif page == "◉  Database Operations":
    section("DATABASE OBSERVABILITY & OPERATIONS", "CONNECTION DISCOVERY • COLLECTION INVENTORY • SERVICE HEALTH")
    a, b, c, d = st.columns(4)
    a.metric("MONGODB STATUS", mongo_status)
    b.metric("ACTIVE DATABASE", db_name or "NOT FOUND")
    c.metric("COLLECTIONS", len(collection_names))
    d.metric("POSTGRES STATUS", postgres_status)
    l, r = st.columns([1.1, 1], gap="small")
    with l:
        panel_title("MONGODB COLLECTION INVENTORY", "Exact collection names from the active database")
        if collection_names:
            inv = []
            for name in collection_names:
                try:
                    n = db[name].count_documents({})
                except Exception:
                    n = -1
                inv.append({"COLLECTION NAME": name, "DOCUMENT COUNT": max(n, 0),
                            "STATUS": "ERROR" if n < 0 else ("ACTIVE" if n else "EMPTY")})
            show_df(pd.DataFrame(inv), height=250)
        else:
            st.warning("No collections detected. Confirm the database selected in MongoDB Compass.")
        panel_title("POSTGRESQL TABLE INVENTORY", "Public schema tables with live row estimates")
        try:
            show_df(pg_df("SELECT relname AS \"TABLE\", n_live_tup AS \"LIVE ROWS\" FROM pg_stat_user_tables ORDER BY relname"), height=250)
        except Exception as e:
            st.info("PostgreSQL inventory unavailable: " + str(e))
    with r:
        panel_title("SERVICE CONNECTIVITY", "Current configured endpoints")
        row_line("MongoDB endpoint", "localhost:27017", "ok" if mongo_error is None else "bad")
        row_line("Database selected", db_name or "—")
        row_line("PostgreSQL endpoint", f'localhost:{PG_MAIN["port"]} • {postgres_status}', "ok" if postgres_status == "ONLINE" else "bad")
        row_line("PostgreSQL logical replicas", "5433 / 5434 · see Replication Health")
        row_line("Refresh timestamp", now.strftime("%H:%M:%S"))
        if st.button("REFRESH DATABASE DATA"):
            st.cache_resource.clear()
            st.rerun()
    st.caption("Replica health for PostgreSQL and MongoDB is on the Replication Health page.")
    section("SHARDED CLUSTER · COLLECTION COUNTS", "LIVE VIA MONGOS ROUTER")
    ops_snap = cluster_snapshot()
    if ops_snap["ok"] and ops_snap["counts"]:
        show_df(pd.DataFrame([{"COLLECTION": c["COLLECTION"], "DOCUMENTS (mongos)": c["CLUSTER"],
                               "SHARDED": "YES" if c["SHARDED"] else "NO"} for c in ops_snap["counts"]]), height=220)
    elif ops_snap["ok"]:
        st.info(f"mongos is online, but no collections were found in {SHARDED_DB}.")
    else:
        st.info("The mongos router is not reachable, so no cluster counts are shown.")
