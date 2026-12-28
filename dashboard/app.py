"""MetroMart | Enterprise analytics dashboard powered by the existing AWS backend."""
from __future__ import annotations

import json
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path

import boto3
import pandas as pd
import plotly.express as px
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from dashboard.analytics_helpers import (
    SECTIONS, filter_choices, filter_date_range, fmt, numeric, payment_match_rate,
    quality_score, redact_error, safe_identifier, scan_estimate, sum_or_none,
)
from src.analytics.query_runner import AthenaQueryRunner
from src.catalog.glue_catalog_manager import GlueCatalogManager

st.set_page_config(page_title="MetroMart | Data Intelligence", page_icon="🛒",
                   layout="wide", initial_sidebar_state="expanded")

PALETTE = ["#087F79", "#365F91", "#DB9C43", "#A56EBB", "#6C8596", "#D66D63"]
PAGES = ["Overview", *SECTIONS, "System Health"]
st.markdown("""
<style>
.stApp {background:#f5f7fa;}
[data-testid="stSidebar"] {background:#122a42; border-right:1px solid #223c56;}
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"] p,
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"] h2,
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"] h3,
[data-testid="stSidebar"] label,
[data-testid="stSidebar"] small {color:#e7eff8;}
[data-testid="stSidebar"] [data-testid="stMetric"] {background:#203e58;border:1px solid #3c586f;border-top:3px solid #5acbc0;}
[data-testid="stSidebar"] [data-testid="stMetricValue"] {color:#e7eff8;}
[data-testid="stSidebar"] [data-testid="stAlert"] [data-testid="stMarkdownContainer"] p {color:#142c46;}
[data-testid="stSidebar"] [data-testid="stMetricLabel"] {color:#c3d4e5;}
[data-testid="stSidebar"] [data-testid="stButton"] button {background:#24455e; color:white;border:1px solid #416579;}
[data-testid="stSidebar"] [data-testid="stButton"] button:hover {background:#0e7d78;color:white;}
[data-testid="stSidebar"] [data-testid="stRadio"] label {padding:5px 1px;}
[data-testid="stSidebar"] [data-testid="stRadio"] label:hover {background:#203f59;border-radius:6px;}
.block-container {max-width:1450px;padding-top:2.5rem;padding-bottom:2rem;}
[data-testid="stMetric"] {background:#fff;border:1px solid #e0e7ee;border-top:3px solid #0b857c;border-radius:12px;padding:16px 18px;min-height:105px;}
[data-testid="stMetricLabel"] {font-weight:600;color:#526779;}
[data-testid="stMetricValue"] {font-weight:700;color:#112c46;font-size:1.7rem;}
[data-testid="stVerticalBlockBorderWrapper"] {background:#fff;border-radius:12px;}
.mm-hero {background:linear-gradient(120deg,#122d48,#1c4c62);padding:26px 28px;border-radius:14px;color:#fff;margin:0 0 10px;display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:15px;}
.mm-hero h1 {color:#fff;font-size:2rem;letter-spacing:-.035em;margin:0;padding:0;}
.mm-hero p {margin:4px 0 0;color:#c6d9e8;font-size:.93rem;}
.mm-tag {color:#a6e9dd;background:#113f46;border:1px solid #3a6f75;border-radius:999px;padding:7px 12px;font-size:.78rem;font-weight:700;white-space:nowrap;}
.mm-sidebar-brand {padding:8px 0 18px;border-bottom:1px solid #36516b;margin-bottom:14px;}
.mm-sidebar-brand strong {font-size:1.55rem;color:#fff;letter-spacing:-.04em;}
.mm-sidebar-brand span {display:block;color:#9bb7cf;font-size:.76rem;margin-top:3px;}
.mm-foot {border-top:1px solid #dce5ed;margin-top:28px;padding-top:12px;color:#607488;font-size:.8rem;}
</style>
<div class="mm-hero"><div><h1>MetroMart</h1><p>Retail data intelligence · Business analytics &amp; operations</p></div><span class="mm-tag">AWS / LIVE MODE</span></div>
""", unsafe_allow_html=True)

try:
    CONFIG = json.loads((ROOT / "config" / "analytics_config.json").read_text())
    AWS = CONFIG["aws"]
except (OSError, ValueError, KeyError) as error:
    st.error(f"Analytics configuration unavailable: {redact_error(error)}")
    st.stop()

for key, initial in (("mm_results", {}), ("mm_errors", {}), ("mm_history", []),
                     ("mm_health", None), ("mm_cloudwatch", None)):
    if key not in st.session_state:
        st.session_state[key] = initial

RESULTS = st.session_state["mm_results"]
ERRORS = st.session_state["mm_errors"]
HISTORY = st.session_state["mm_history"]


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def session():
    return boto3.Session(profile_name=AWS["profile"], region_name=AWS["region"])


def probe_services():
    """Live, read-only service checks. No Athena queries or resource creation."""
    report = {"time": now_iso(), "services": [], "tables": [],
              "catalog_ok": False, "parquet_seen": None}
    try:
        sdk = session()
    except Exception as error:
        report["services"].append({"Service": "AWS SDK", "Status": "ERROR",
                                  "Details": redact_error(error)})
        return report

    def probe(name, operation):
        try:
            detail = operation()
            report["services"].append({"Service": name, "Status": "PASS", "Details": detail})
        except Exception as error:
            report["services"].append({"Service": name, "Status": "ERROR",
                                      "Details": redact_error(error)})

    def identity():
        arn = sdk.client("sts").get_caller_identity()["Arn"]
        if arn.endswith(":root"):
            raise RuntimeError("Root identity detected. Use restricted analytics IAM profile.")
        return redact_error(arn)

    def s3():
        objects = sdk.client("s3").list_objects_v2(
            Bucket=AWS["bucket"], Prefix="curated/", MaxKeys=1000)
        data = [item for item in objects.get("Contents", [])
                if item["Key"].lower().endswith(".parquet") and item.get("Size", 0) > 0]
        report["parquet_seen"] = bool(data)
        scope = " (first page only)" if objects.get("IsTruncated") else ""
        return f"Curated list allowed; {len(data)} Parquet objects found{scope}"

    def glue():
        manager = GlueCatalogManager(client=sdk.client("glue"))
        manager.validate_database()
        report["tables"] = sorted(t["Name"] for t in manager.list_tables())
        report["catalog_ok"] = True
        return f"{AWS['database']} · {len(report['tables'])} registered tables"

    def athena():
        group = sdk.client("athena").get_work_group(WorkGroup=AWS["workgroup"])["WorkGroup"]
        if group.get("State") != "ENABLED":
            raise RuntimeError("Athena workgroup is not enabled")
        return f"Workgroup {AWS['workgroup']} enabled (query execution tested separately)"

    def cloudwatch():
        metrics = sdk.client("cloudwatch").list_metrics(Namespace="AWS/Athena")
        found = metrics.get("Metrics", [])
        report["cloudwatch_metrics"] = found
        return f"Metric discovery allowed · {len(found)} metric descriptors on first page"

    probe("AWS STS / IAM", identity)
    if report["services"][-1]["Status"] != "PASS":
        return report
    probe("Amazon S3", s3)
    probe("AWS Glue Catalog", glue)
    probe("Amazon Athena", athena)
    probe("Amazon CloudWatch", cloudwatch)
    return report


if st.session_state["mm_health"] is None:
    with st.spinner("Checking live AWS services…"):
        st.session_state["mm_health"] = probe_services()

HEALTH = st.session_state["mm_health"]


def refresh_health():
    st.session_state["mm_health"] = None
    st.session_state["mm_cloudwatch"] = None
    st.rerun()


def service_pass(service):
    return any(item["Service"] == service and item["Status"] == "PASS"
               for item in HEALTH["services"])


def table_ready(section):
    return HEALTH["catalog_ok"] and SECTIONS[section][1].issubset(set(HEALTH["tables"]))


def can_run(section):
    return table_ready(section) and service_pass("AWS STS / IAM") and service_pass("Amazon Athena")


def submit(section, *, sql=None):
    """Run the existing AthenaQueryRunner explicitly; retain real results per session."""
    if not service_pass("AWS STS / IAM") or not service_pass("Amazon Athena"):
        st.error("Verify restricted AWS identity and Athena health before running queries.")
        return False
    if section in SECTIONS and not can_run(section):
        return False
    ERRORS.pop(section, None)
    started = now_iso()
    try:
        # Verify identity again at execution time: a refreshed profile must not be root.
        if session().client("sts").get_caller_identity()["Arn"].endswith(":root"):
            raise RuntimeError("Root identity detected; query not submitted")
        runner = AthenaQueryRunner()
        result = runner.execute(sql) if sql is not None else runner.execute_file(
            ROOT / "sql" / SECTIONS[section][0])
        if result.get("status") != "SUCCEEDED":
            raise RuntimeError("Athena did not report SUCCEEDED")
        stats = result.get("statistics", {})
        RESULTS[section] = {**result, "loaded_at": now_iso()}
        HISTORY.append({"Analysis": section, "Status": "SUCCEEDED", "Time (UTC)": started,
                        "Rows": len(result["data"]),
                        "Scanned bytes": stats.get("DataScannedInBytes"),
                        "Execution ms": stats.get("TotalExecutionTimeInMillis"),
                        "Query ID": result.get("query_id")})
        return True
    except Exception as error:
        ERRORS[section] = redact_error(error)
        HISTORY.append({"Analysis": section, "Status": "FAILED", "Time (UTC)": started,
                        "Rows": None, "Scanned bytes": None,
                        "Execution ms": None, "Query ID": None})
        return False


def result_frame(section):
    entry = RESULTS.get(section)
    return entry["data"] if entry else pd.DataFrame()


def choice_filter(frame, column, title, key):
    if column not in frame:
        return frame
    options = sorted(frame[column].dropna().astype(str).unique().tolist())
    selected = st.multiselect(title, options, placeholder="All", key=key)
    return filter_choices(frame, column, selected)


def date_filter(frame, column, key):
    if column not in frame:
        return frame
    dates = pd.to_datetime(frame[column], errors="coerce", utc=True).dt.date.dropna()
    if dates.empty:
        return frame
    selected = st.date_input("Date range (UTC)", value=(dates.min(), dates.max()),
                             min_value=dates.min(), max_value=dates.max(), key=key)
    if isinstance(selected, (tuple, list)) and len(selected) == 2:
        return filter_date_range(frame, column, *selected)
    return frame


def plot(fig):
    fig.update_layout(
        template="plotly_white", paper_bgcolor="#ffffff", plot_bgcolor="#ffffff",
        colorway=PALETTE, font=dict(color="#294258", size=12),
        margin=dict(l=15, r=15, t=45, b=20), height=335,
        legend_title_text="", hoverlabel=dict(bgcolor="#ffffff"),
    )
    fig.update_xaxes(showgrid=False, zeroline=False)
    fig.update_yaxes(gridcolor="#e9eef4", zeroline=False)
    st.plotly_chart(fig, width="stretch", config={"displaylogo": False})


def panel(title):
    st.markdown(f"#### {title}")


def status_counts(df, col):
    return df[col].fillna("UNKNOWN").value_counts().rename_axis("status").reset_index(name="records")


def donut(df, col, title):
    counts = status_counts(df, col)
    plot(px.pie(counts, names="status", values="records", hole=.61,
                title=title, color_discrete_sequence=PALETTE))


def result_meta(entry):
    stats = entry.get("statistics", {})
    cols = st.columns(3)
    cols[0].metric("Returned rows", f"{len(entry['data']):,}")
    scanned = stats.get("DataScannedInBytes")
    cols[1].metric("Scanned data", fmt(scanned / (1024**2) if scanned is not None else None,
                                       suffix=" MiB", digits=3))
    millis = stats.get("TotalExecutionTimeInMillis")
    cols[2].metric("Query time", fmt(millis, suffix=" ms"))
    st.caption(f"Last successful execution: {entry['loaded_at']} UTC · Athena result, not simulated.")
    with st.expander("Execution details"):
        st.write("Query ID:", entry.get("query_id"))
        st.json(stats)


def filtered_view(section, source):
    # Filters operate on returned rows; they do not launch new queries.
    df = source.copy()
    with st.container(border=True):
        panel("Filters")
        st.caption("Filters apply to the loaded result, not AWS scan volume. Leave selections empty for all.")
        if section == "Daily Sales":
            a, b, c = st.columns(3)
            with a:
                df = date_filter(df, "sales_date", "sales_date")
            with b:
                df = choice_filter(df, "channel", "Channel", "sales_channel")
            with c:
                df = choice_filter(df, "city", "City", "sales_city")
        elif section == "Top Products":
            df = choice_filter(df, "product_id", "Product", "top_product")
        elif section == "Payment Reconciliation":
            df = choice_filter(df, "reconciliation_status", "Reconciliation status", "payment_status")
        elif section == "Inventory Movement":
            a, b = st.columns(2)
            with a:
                df = choice_filter(df, "location_id", "Location", "inventory_location")
            with b:
                df = choice_filter(df, "product_id", "Product", "inventory_product")
        elif section == "Delivery Performance":
            a, b = st.columns(2)
            with a:
                df = choice_filter(df, "delivery_status", "Delivery status", "delivery_status")
            with b:
                df = choice_filter(df, "location_id", "Location", "delivery_location")
        else:
            a, b = st.columns(2)
            with a:
                df = choice_filter(df, "source_name", "Source", "quality_source")
            with b:
                df = choice_filter(df, "run_id", "Processing run", "quality_run")
    return df


def render_sales(df):
    df = numeric(df, ["total_net_sales", "total_quantity", "total_orders"])
    a,b,c = st.columns(3)
    a.metric("Net sales", fmt(sum_or_none(df,"total_net_sales"), prefix="₹",digits=2))
    b.metric("Units sold", fmt(sum_or_none(df,"total_quantity")))
    c.metric("Sales groups", f"{len(df):,}", help="Day × channel × city groups, not unique orders.")
    daily = df.groupby(["sales_date","channel"], as_index=False, dropna=False)["total_net_sales"].sum(min_count=1)
    city = df.groupby("city",as_index=False, dropna=False)["total_net_sales"].sum(min_count=1)
    left,right = st.columns([1.55,1])
    with left:
        plot(px.line(daily.sort_values("sales_date"),x="sales_date",y="total_net_sales",
                     color="channel",markers=True,title="Revenue trend by channel",
                     labels={"sales_date":"Date","total_net_sales":"Net sales (₹)","channel":"Channel"},
                     color_discrete_sequence=PALETTE))
    with right:
        plot(px.bar(city.sort_values("total_net_sales"),x="total_net_sales",y="city",
                    orientation="h",title="Revenue by city",
                    labels={"total_net_sales":"Net sales (₹)","city":"City"},color_discrete_sequence=PALETTE))
    return df


def render_products(df):
    df = numeric(df,["total_net_sales","total_quantity","revenue_rank","quantity_rank"])
    a,b = st.columns(2)
    a.metric("Products in ranked result",f"{df['product_id'].nunique():,}")
    b.metric("Net sales of listed products",fmt(sum_or_none(df,"total_net_sales"),prefix="₹",digits=2))
    a,b = st.columns(2)
    with a:
        revenue = df[df.revenue_rank <= 10].sort_values("total_net_sales")
        plot(px.bar(revenue,x="total_net_sales",y="product_id",orientation="h",
                    title="Top 10 by net sales",labels={"total_net_sales":"Net sales (₹)","product_id":"Product"},
                    color_discrete_sequence=PALETTE))
    with b:
        qty = df[df.quantity_rank <= 10].sort_values("total_quantity")
        plot(px.bar(qty,x="total_quantity",y="product_id",orientation="h",title="Top 10 by quantity",
                    labels={"total_quantity":"Quantity","product_id":"Product"},color_discrete_sequence=PALETTE[1:]))
    return df


def render_payments(df):
    df = numeric(df,["expected_amount","paid_amount","amount_difference"])
    matched = int(df.reconciliation_status.eq("MATCHED").sum())
    a,b,c,d = st.columns(4)
    a.metric("Reconciliation rows", f"{len(df):,}")
    b.metric("Matched", f"{matched:,}")
    c.metric("Exceptions", f"{len(df)-matched:,}")
    d.metric("Match rate", fmt(payment_match_rate(df),suffix="%",digits=1))
    a,b = st.columns([1,1.25])
    with a:
        donut(df,"reconciliation_status","Reconciliation composition")
    with b:
        totals = df.groupby("reconciliation_status",as_index=False)[["expected_amount","paid_amount"]].sum(min_count=1)
        plot(px.bar(totals,x="reconciliation_status",y=["expected_amount","paid_amount"],barmode="group",
                    title="Expected vs paid",labels={"reconciliation_status":"Status","value":"Amount (₹)","variable":"Amount type"},
                    color_discrete_sequence=PALETTE))
    return df


def render_inventory(df):
    df = numeric(df,["stock_in","stock_out","net_stock_movement"])
    a,b,c = st.columns(3)
    a.metric("Stock in",fmt(sum_or_none(df,"stock_in")))
    b.metric("Stock out",fmt(sum_or_none(df,"stock_out")))
    c.metric("Net movement",fmt(sum_or_none(df,"net_stock_movement")))
    by_location = df.groupby("location_id",as_index=False)[["stock_in","stock_out"]].sum(min_count=1)
    by_product = df.groupby("product_id",as_index=False)["net_stock_movement"].sum(min_count=1)
    a,b = st.columns(2)
    with a:
        plot(px.bar(by_location,x="location_id",y=["stock_in","stock_out"],barmode="group",
                    title="Inventory movements by location",labels={"location_id":"Location","value":"Units"},
                    color_discrete_sequence=PALETTE))
    with b:
        top = by_product.assign(_volume=by_product.net_stock_movement.abs()).nlargest(15,"_volume")
        plot(px.bar(top.sort_values("net_stock_movement"),y="product_id",x="net_stock_movement",orientation="h",
                    title="Largest net product movements",labels={"product_id":"Product","net_stock_movement":"Net units"},
                    color_discrete_sequence=PALETTE))
    return df


def render_delivery(df):
    df = numeric(df,["open_order_age_hours"])
    missing = int(df.delivery_status.eq("NO_DELIVERY_EVENT").sum())
    delivered = int(df.delivery_status.astype(str).str.upper().eq("DELIVERED").sum())
    open_df = df[~df.delivery_status.astype(str).str.upper().eq("DELIVERED")].copy()
    a,b,c,d = st.columns(4)
    a.metric("Orders analysed",f"{len(df):,}")
    b.metric("Delivered",f"{delivered:,}")
    c.metric("No delivery event",f"{missing:,}")
    avg = open_df.open_order_age_hours.mean()
    d.metric("Avg. open age",fmt(avg,suffix=" h",digits=1))
    a,b = st.columns(2)
    with a:
        donut(df,"delivery_status","Latest delivery status")
    with b:
        if open_df.open_order_age_hours.dropna().empty:
            st.info("No open-order ageing values in filtered results.")
        else:
            plot(px.histogram(open_df,x="open_order_age_hours",nbins=20,title="Open-order ageing distribution",
                              labels={"open_order_age_hours":"Age (hours)"},color_discrete_sequence=PALETTE))
    return df


def render_quality(df):
    df = numeric(df,["total_records","valid_records","rejected_records","quality_percentage","freshness_minutes"])
    a,b,c,d = st.columns(4)
    a.metric("Records processed",fmt(sum_or_none(df,"total_records")))
    b.metric("Valid records",fmt(sum_or_none(df,"valid_records")))
    c.metric("Rejected records",fmt(sum_or_none(df,"rejected_records")))
    d.metric("Weighted quality",fmt(quality_score(df),suffix="%",digits=2))
    a,b = st.columns(2)
    with a:
        plot(px.bar(df,x="source_name",y="quality_percentage",color="run_id",barmode="group",
                    title="Quality by source and run",labels={"source_name":"Source","quality_percentage":"Valid (%)","run_id":"Run"},
                    color_discrete_sequence=PALETTE))
    with b:
        plot(px.bar(df,x="source_name",y="freshness_minutes",color="run_id",barmode="group",
                    title="Quality report freshness by source and run",labels={"source_name":"Source","freshness_minutes":"Minutes","run_id":"Run"},
                    color_discrete_sequence=PALETTE))
    return df


RENDERERS = {
    "Daily Sales": render_sales, "Top Products": render_products,
    "Payment Reconciliation": render_payments, "Inventory Movement": render_inventory,
    "Delivery Performance": render_delivery, "Data Quality & Freshness": render_quality,
}

REQUIRED_COLUMNS = {
    "Daily Sales": {"sales_date", "channel", "city", "total_net_sales", "total_quantity"},
    "Top Products": {"product_id", "total_net_sales", "total_quantity", "revenue_rank","quantity_rank"},
    "Payment Reconciliation": {"reconciliation_status","expected_amount","paid_amount","amount_difference"},
    "Inventory Movement": {"location_id","product_id","stock_in","stock_out","net_stock_movement"},
    "Delivery Performance": {"delivery_status","location_id","open_order_age_hours"},
    "Data Quality & Freshness": {"source_name","run_id","total_records","valid_records","rejected_records","quality_percentage","freshness_minutes"},
}

DESCRIPTIONS = {
    "Daily Sales":"Daily net sales, quantities, channels and cities.",
    "Top Products":"Separate top-ten rankings by revenue and quantity.",
    "Payment Reconciliation":"Identify unpaid orders, unmatched payments and amount mismatches.",
    "Inventory Movement":"Track inbound, outbound and net stock movement by product and location.",
    "Delivery Performance":"Latest delivery status, open-order ageing and missing events.",
    "Data Quality & Freshness":"Run-level quality, rejected records and quality report freshness.",
}


def analytics_page(section):
    st.header(section)
    st.caption(DESCRIPTIONS[section])
    with st.expander("Athena SQL", expanded=False):
        path = ROOT / "sql" / SECTIONS[section][0]
        if path.is_file():
            st.code(path.read_text(),language="sql")
        else:
            st.error(f"SQL file not found: {path.name}")
    if not HEALTH["catalog_ok"]:
        st.warning("Glue Catalog cannot be read. Check System Health and refresh AWS status.")
    elif not table_ready(section):
        missing = SECTIONS[section][1] - set(HEALTH["tables"])
        st.warning("Awaiting curated dataset integration.")
        st.write("Missing Glue tables:", ", ".join(sorted(missing)))
    elif not can_run(section):
        st.warning("AWS identity or Athena workgroup health check is not passing.")
    else:
        st.caption("Queries run only when requested. Reloading a page or changing filters will not rescan S3.")
    if st.button("Run Athena analysis",type="primary",disabled=not can_run(section),key=f"run_{section}"):
        with st.spinner("Executing live AWS Athena SQL…"):
            submit(section)
    if section in ERRORS:
        st.error(f"Latest query failed: {ERRORS[section]}")
        if section in RESULTS:
            st.info("Showing the previous successful result below.")
    if section not in RESULTS:
        st.info("No successful business query has been loaded in this session.")
        return
    entry = RESULTS[section]
    result_meta(entry)
    source = entry["data"]
    if source.empty:
        st.info("Athena succeeded, but returned no business rows.")
        return
    missing_cols = REQUIRED_COLUMNS[section] - set(source.columns)
    if missing_cols:
        st.error("SQL result schema does not match the dashboard. Missing: " + ", ".join(sorted(missing_cols)))
        st.dataframe(source,width="stretch")
        return
    df = filtered_view(section,source)
    if df.empty:
        st.info("No rows match the selected filters.")
        return
    df = RENDERERS[section](df)
    with st.container(border=True):
        panel("Query results")
        st.caption(f"{len(df):,} of {len(source):,} returned rows")
        st.dataframe(df,width="stretch",hide_index=True)
        st.download_button("Download filtered CSV",df.to_csv(index=False).encode("utf-8"),
                           file_name=SECTIONS[section][0].replace(".sql",".csv"),mime="text/csv")


def overview():
    st.header("Executive Overview")
    st.caption("Actual AWS business intelligence, catalog readiness and operational visibility.")
    exec_available = HEALTH["catalog_ok"] and ("orders" in HEALTH["tables"] or any(
        table_ready(section) for section in ("Daily Sales","Payment Reconciliation","Data Quality & Freshness")))
    if st.button("Load executive KPIs",type="primary",
                 disabled=not exec_available or not service_pass("AWS STS / IAM") or not service_pass("Amazon Athena")):
        with st.spinner("Loading available business KPIs from Athena…"):
            for section in ("Daily Sales","Payment Reconciliation","Data Quality & Freshness"):
                if can_run(section):
                    submit(section)
            if HEALTH["catalog_ok"] and "orders" in HEALTH["tables"]:
                db = safe_identifier(AWS["database"])
                submit("Executive order count",sql=f"""
                    SELECT COUNT(DISTINCT order_id) AS total_orders
                    FROM {db}.orders
                    WHERE UPPER(order_status) NOT IN ('CANCELLED','RETURNED')
                """)
    sales = result_frame("Daily Sales")
    orders = result_frame("Executive order count")
    payments = result_frame("Payment Reconciliation")
    quality = result_frame("Data Quality & Freshness")
    a,b,c,d = st.columns(4)
    a.metric("Net revenue",fmt(sum_or_none(sales,"total_net_sales"),prefix="₹",digits=2))
    b.metric("Unique orders",fmt(sum_or_none(orders,"total_orders")),
             help="Distinct eligible order IDs, not the sum of grouped order counts.")
    c.metric("Weighted quality",fmt(quality_score(quality),suffix="%",digits=2))
    d.metric("Payment match rate",fmt(payment_match_rate(payments),suffix="%",digits=1))
    st.caption("KPIs reflect the latest successful queries in this browser session; — means no applicable result. Load KPIs again to refresh.")
    for name in ("Daily Sales","Executive order count","Payment Reconciliation","Data Quality & Freshness"):
        if name in ERRORS:
            st.warning(f"{name}: latest refresh failed. {ERRORS[name]}")
    if not HEALTH["catalog_ok"]:
        st.warning("Catalog health is not available. See System Health.")
    elif not HEALTH["tables"]:
        st.info("The cloud infrastructure is reachable, but no curated tables are registered yet. No business values have been invented.")
    st.markdown("### Data lake readiness")
    with st.container(border=True):
        cols = st.columns(4)
        cols[0].metric("Registered tables",len(HEALTH["tables"]) if HEALTH["catalog_ok"] else "—")
        cols[1].metric("Ready analytics",f"{sum(table_ready(s) for s in SECTIONS)}/6" if HEALTH["catalog_ok"] else "—")
        cols[2].metric("Successful session queries",sum(h["Status"]=="SUCCEEDED" for h in HISTORY))
        cols[3].metric("Live service checks",f"{sum(x['Status']=='PASS' for x in HEALTH['services'])}/{len(HEALTH['services'])}")
        st.caption("Analytics data flow")
        flow = st.columns(4)
        for col, stage, state in zip(flow, ("S3 curated","Glue Catalog","Athena SQL","Streamlit"), (
            "Parquet observed" if HEALTH["parquet_seen"] else ("Awaiting Parquet" if HEALTH["parquet_seen"] is False else "Not checked"),
            "Catalog readable" if HEALTH["catalog_ok"] else "Not verified",
            "Workgroup enabled" if service_pass("Amazon Athena") else "Not verified",
            "Interface running",
        )):
            with col:
                st.markdown("**" + stage + "**")
                st.caption(state)
        ready = pd.DataFrame([{"Analysis":name,"Required tables":", ".join(sorted(spec[1])),
                               "Catalog readiness":"READY" if table_ready(name) else
                               ("WAITING" if HEALTH["catalog_ok"] else "UNKNOWN")}
                              for name,spec in SECTIONS.items()])
        st.dataframe(ready,hide_index=True,width="stretch")
    if not sales.empty and {"sales_date","channel","total_net_sales"}.issubset(sales.columns):
        trend = numeric(sales,["total_net_sales"]).groupby(["sales_date","channel"],as_index=False)["total_net_sales"].sum(min_count=1)
        plot(px.line(trend.sort_values("sales_date"),x="sales_date",y="total_net_sales",color="channel",markers=True,
                     title="Revenue trend by channel",color_discrete_sequence=PALETTE,
                     labels={"sales_date":"Date","total_net_sales":"Net sales (₹)"}))
    st.markdown("### AWS infrastructure")
    st.dataframe(pd.DataFrame(HEALTH["services"]),hide_index=True,width="stretch")
    st.caption(f"Live service status checked: {HEALTH['time']}.")


def system_health():
    st.header("System Health & Monitoring")
    st.caption("Live read-only service probes and actual Athena execution telemetry.")
    if st.button("Refresh live service checks",type="primary"):
        refresh_health()
    st.dataframe(pd.DataFrame(HEALTH["services"]),width="stretch",hide_index=True)
    st.caption(f"Last checked: {HEALTH['time']} · Access checks do not prove every AWS operation is permitted.")
    with st.container(border=True):
        panel("Catalog and storage")
        st.write("Glue database:",AWS["database"])
        st.write("Curated Parquet observed:", "Yes" if HEALTH["parquet_seen"] is True else
                 "Not observed in listing" if HEALTH["parquet_seen"] is False else "Unknown")
        st.write("Registered tables:",", ".join(HEALTH["tables"]) or "None detected")
    st.markdown("### Athena query telemetry")
    if st.button("Run live Athena smoke test",disabled=not service_pass("AWS STS / IAM") or not service_pass("Amazon Athena")):
        with st.spinner("Verifying Athena query execution…"):
            submit("Athena smoke test",sql="SELECT 1 AS connectivity_test")
    if "Athena smoke test" in ERRORS:
        st.error(ERRORS["Athena smoke test"])
    if "Athena smoke test" in RESULTS:
        value = RESULTS["Athena smoke test"]["data"]
        ok = not value.empty and str(value.iloc[0,0]) == "1"
        st.success("Latest successful Athena smoke test returned 1.") if ok else st.warning("Unexpected smoke-test result.")
    history = pd.DataFrame(HISTORY)
    if not history.empty:
        succeeded = history[history["Status"]=="SUCCEEDED"]
        scanned = sum_or_none(succeeded,"Scanned bytes")
        a,b,c = st.columns(3)
        a.metric("Successful queries",len(succeeded))
        b.metric("Failed attempts",len(history)-len(succeeded))
        c.metric("Observed scan volume",fmt(scanned/(1024**2) if scanned is not None else None,suffix=" MiB",digits=3))
        with st.expander("Optional scan-cost estimate"):
            rate = st.number_input("Your verified USD rate per decimal TB",min_value=0.0,value=0.0,step=0.5)
            if rate > 0:
                st.metric("Illustrative scan-only estimate",fmt(scan_estimate(scanned,rate),prefix="$",digits=6))
                st.caption("Raw byte-volume × supplied rate only. Excludes minimums, rounding and other AWS charges; not a billing report.")
        st.dataframe(history.iloc[::-1],hide_index=True,width="stretch")
        st.download_button("Download query telemetry CSV",history.to_csv(index=False).encode("utf-8"),
                           "athena_query_telemetry.csv","text/csv")
    else:
        st.info("No queries have been run from this browser session yet.")
    st.markdown("### CloudWatch metrics")
    metrics = HEALTH.get("cloudwatch_metrics",[])
    if not service_pass("Amazon CloudWatch"):
        st.warning("CloudWatch metric discovery did not pass or was not attempted.")
    elif not metrics:
        st.info("No AWS/Athena metric descriptors returned. This does not mean that the service is unhealthy.")
    else:
        def metric_label(i):
            m = metrics[i]
            dims = ", ".join(f"{d['Name']}={d['Value']}" for d in m.get("Dimensions",[]))
            return f"{m['MetricName']} | {dims or 'No dimensions'}"
        idx = st.selectbox("Discovered Athena metric",range(len(metrics)),format_func=metric_label)
        if st.button("Fetch last 24 hours of selected metric"):
            m = metrics[idx]
            try:
                end = datetime.now(timezone.utc)
                response = session().client("cloudwatch").get_metric_statistics(
                    Namespace=m["Namespace"],MetricName=m["MetricName"],Dimensions=m.get("Dimensions",[]),
                    StartTime=end-timedelta(hours=24),EndTime=end,Period=3600,Statistics=["Average"])
                st.session_state["mm_cloudwatch"] = {"label":metric_label(idx),"points":response.get("Datapoints",[])}
            except Exception as error:
                st.session_state["mm_cloudwatch"] = None
                st.error(f"CloudWatch metric read failed: {redact_error(error)}")
        saved = st.session_state["mm_cloudwatch"]
        if saved and saved["label"] == metric_label(idx):
            points = pd.DataFrame(saved["points"])
            if points.empty:
                st.info("No metric datapoints returned for this time window.")
            else:
                plot(px.line(points.sort_values("Timestamp"),x="Timestamp",y="Average",markers=True,
                             title=saved["label"],color_discrete_sequence=PALETTE))
                st.dataframe(points.sort_values("Timestamp",ascending=False),hide_index=True,width="stretch")
    report = {"checked_at":HEALTH["time"],"region":AWS["region"],"services":HEALTH["services"],
              "registered_tables":HEALTH["tables"],"parquet_observed":HEALTH["parquet_seen"],
              "query_history":HISTORY}
    st.download_button("Download operational health report",json.dumps(report,indent=2,default=str),
                       file_name="metromart_operational_health.json",mime="application/json")
    st.caption("Telemetry covers queries run in this session plus discovered AWS metrics; pipeline run history and alarms need the team's operational reports.")


with st.sidebar:
    st.markdown('<div class="mm-sidebar-brand"><strong>MetroMart</strong><span>DATA INTELLIGENCE WORKSPACE</span></div>',
                unsafe_allow_html=True)
    page = st.radio("Analytics workspace",PAGES,label_visibility="collapsed")
    st.divider()
    st.markdown("### Environment")
    st.caption(f"AWS · {AWS['region']}")
    st.caption(f"Database: {AWS['database']}")
    st.caption(f"Workgroup: {AWS['workgroup']}")
    if service_pass("AWS STS / IAM") and service_pass("AWS Glue Catalog"):
        st.success("Restricted IAM and Glue connected")
    else:
        st.warning("AWS connection needs attention")
    st.metric("Registered tables",len(HEALTH["tables"]) if HEALTH["catalog_ok"] else "—")
    if st.button("Refresh AWS status"):
        refresh_health()
    st.caption("Queries run on demand. No sample business values.")

if page == "Overview":
    overview()
elif page == "System Health":
    system_health()
else:
    analytics_page(page)

st.markdown('<div class="mm-foot">MetroMart · AWS Serverless Data Lake &nbsp; | &nbsp; HCL Hackathon · Day 7</div>',
            unsafe_allow_html=True)
