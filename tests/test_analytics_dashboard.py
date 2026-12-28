"""Offline tests for MetroMart dashboard helpers and Streamlit page wiring."""
import json
import shutil
import sys
import types
from datetime import date
from pathlib import Path

import boto3
import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

from dashboard.analytics_helpers import (
    SECTIONS, filter_choices, filter_date_range, fmt, payment_match_rate,
    quality_score, redact_error, safe_identifier, scan_estimate, sum_or_none,
)

ROOT = Path(__file__).resolve().parents[1]


def test_kpi_semantics():
    assert quality_score(pd.DataFrame({"valid_records":[90,1],"total_records":[100,1]})) == pytest.approx(100*91/101)
    assert quality_score(pd.DataFrame({"valid_records":[0],"total_records":[0]})) is None
    assert payment_match_rate(pd.DataFrame({"reconciliation_status":["MATCHED","UNPAID_ORDER"]})) == 50
    assert payment_match_rate(pd.DataFrame()) is None
    assert sum_or_none(pd.DataFrame({"a":["invalid"]}),"a") is None
    assert fmt(None) == "—"
    assert fmt(12.34,prefix="₹",digits=2) == "₹12.34"


def test_filters_and_cost():
    df = pd.DataFrame({"city":["Pune","Mumbai"],"sales_date":["2026-12-01","2026-12-02"]})
    assert len(filter_choices(df,"city",["Pune"])) == 1
    assert len(filter_choices(df,"city",[])) == 2
    assert len(filter_date_range(df,"sales_date",date(2026,12,2),date(2026,12,2))) == 1
    assert scan_estimate(1_000_000_000_000,5) == 5
    assert safe_identifier("metromart_catalog") == "metromart_catalog"
    with pytest.raises(ValueError):
        safe_identifier("unsafe name;")
    assert "123456789012" not in redact_error("arn:aws:iam::123456789012:user/test")


FRAMES = {
    "daily_sales.sql": pd.DataFrame({"sales_date":["2026-12-01","2026-12-02"],"channel":["STORE","WEB"],"city":["Mumbai","Pune"],"total_orders":["1","1"],"total_quantity":["2","3"],"total_net_sales":["200","300"]}),
    "top_products.sql": pd.DataFrame({"product_id":["P1","P2"],"total_net_sales":["300","200"],"total_quantity":["3","2"],"revenue_rank":["1","2"],"quantity_rank":["1","2"]}),
    "payment_reconciliation.sql": pd.DataFrame({"order_id":["O1","O2"],"expected_amount":["200","300"],"paid_amount":["200","0"],"amount_difference":["0","300"],"reconciliation_status":["MATCHED","UNPAID_ORDER"]}),
    "inventory_analysis.sql": pd.DataFrame({"product_id":["P1","P2"],"location_id":["L1","L2"],"stock_in":["10","7"],"stock_out":["2","3"],"net_stock_movement":["8","4"]}),
    "delivery_analysis.sql": pd.DataFrame({"order_id":["O1","O2"],"delivery_status":["DELIVERED","NO_DELIVERY_EVENT"],"location_id":["L1",None],"open_order_age_hours":["0","12"]}),
    "data_quality.sql": pd.DataFrame({"run_id":["R1","R1"],"source_name":["orders","payments"],"total_records":["10","5"],"valid_records":["9","5"],"rejected_records":["1","0"],"quality_percentage":["90","100"],"freshness_minutes":["3","6"]}),
}


@pytest.fixture
def app_factory(tmp_path, monkeypatch):
    # Reproduce project paths without copying or calling production AWS backends.
    (tmp_path/"dashboard").mkdir()
    shutil.copy(ROOT/"dashboard"/"app.py",tmp_path/"dashboard"/"app.py")
    shutil.copy(ROOT/"dashboard"/"analytics_helpers.py",tmp_path/"dashboard"/"analytics_helpers.py")
    (tmp_path/"config").mkdir()
    (tmp_path/"config"/"analytics_config.json").write_text(json.dumps({"aws":{
        "profile":"test-profile","region":"ap-south-1","bucket":"test-bucket",
        "database":"metromart_catalog","workgroup":"primary"}}))
    (tmp_path/"sql").mkdir()
    for filename in FRAMES:
        (tmp_path/"sql"/filename).write_text("SELECT 1")
    state = {"tables":sorted(set().union(*(required for _,required in SECTIONS.values()))),
             "calls":0,"root":False,"metrics":False}

    class Service:
        def get_caller_identity(self):
            return {"Arn":"arn:aws:iam::123456789012:" + ("root" if state["root"] else "user/test")}
        def list_objects_v2(self,**kwargs):
            return {"Contents":[{"Key":"curated/orders/test.parquet","Size":10}]}
        def get_work_group(self,**kwargs):
            return {"WorkGroup":{"State":"ENABLED"}}
        def list_metrics(self,**kwargs):
            return {"Metrics":[{"Namespace":"AWS/Athena","MetricName":"TotalExecutionTime","Dimensions":[]}]} if state["metrics"] else {"Metrics":[]}
        def get_metric_statistics(self,**kwargs):
            return {"Datapoints":[{"Timestamp":"2026-12-28T00:00:00Z","Average":123,"Unit":"Milliseconds"}]}
    class Session:
        def __init__(self,**kwargs):
            pass
        def client(self,name):
            return Service()
    class Catalog:
        def __init__(self,**kwargs):
            pass
        def validate_database(self):
            return {"Name":"metromart_catalog"}
        def list_tables(self):
            return [{"Name":name} for name in state["tables"]]
    class Runner:
        def result(self,frame):
            state["calls"]+=1
            return {"data":frame.copy(),"status":"SUCCEEDED","query_id":"test-query","statistics":{"DataScannedInBytes":0,"TotalExecutionTimeInMillis":123}}
        def execute_file(self,path):
            return self.result(FRAMES[Path(path).name])
        def execute(self,sql):
            return self.result(pd.DataFrame({"total_orders":["2"]}) if "DISTINCT" in sql else pd.DataFrame({"connectivity_test":["1"]}))
    monkeypatch.setattr(boto3,"Session",Session)
    for module_name,class_name,impl in (
        ("src.analytics.query_runner","AthenaQueryRunner",Runner),
        ("src.catalog.glue_catalog_manager","GlueCatalogManager",Catalog),
    ):
        module=types.ModuleType(module_name)
        setattr(module,class_name,impl)
        monkeypatch.setitem(sys.modules,module_name,module)
    return lambda: AppTest.from_file(str(tmp_path/"dashboard"/"app.py"), default_timeout=20),state


def click(at,label):
    next(button for button in at.button if button.label==label).click().run()
    assert not at.exception


def test_empty_catalog_no_fake_metrics(app_factory):
    make,state=app_factory
    state["tables"]=[]
    at=make().run()
    assert not at.exception
    assert state["calls"]==0
    metrics={m.label:m.value for m in at.metric}
    assert metrics["Net revenue"]=="—"
    assert metrics["Unique orders"]=="—"
    at.radio[0].set_value("Daily Sales").run()
    assert not at.exception
    assert next(b for b in at.button if b.label=="Run Athena analysis").disabled
    assert state["calls"]==0


def test_all_eight_pages_with_mock_results(app_factory):
    make,state=app_factory
    at=make().run()
    assert not at.exception
    assert len(at.radio[0].options)==8
    click(at,"Load executive KPIs")
    values={m.label:m.value for m in at.metric}
    assert values["Net revenue"]=="₹500.00"
    assert values["Unique orders"]=="2"
    assert values["Payment match rate"]=="50.0%"
    assert values["Weighted quality"]=="93.33%"
    for section in SECTIONS:
        at.radio[0].set_value(section).run()
        assert not at.exception
        click(at,"Run Athena analysis")
        assert not at.error, f"{section}: {at.error}"
        assert at.dataframe
    # Sales filter must not execute Athena a second time.
    at.radio[0].set_value("Daily Sales").run()
    before=state["calls"]
    next(widget for widget in at.multiselect if widget.label=="Channel").set_value(["WEB"]).run()
    assert not at.exception
    assert state["calls"]==before
    values={m.label:m.value for m in at.metric}
    assert values["Net sales"]=="₹300.00"
    at.radio[0].set_value("System Health").run()
    assert not at.exception
    click(at,"Run live Athena smoke test")
    assert not at.error


def test_root_identity_prevents_execution(app_factory):
    make,state=app_factory
    state["root"]=True
    at=make().run()
    assert not at.exception
    assert next(b for b in at.button if b.label=="Load executive KPIs").disabled
    assert state["calls"]==0


def test_cloudwatch_metric_read(app_factory):
    make,state=app_factory
    state["metrics"]=True
    at=make().run()
    at.radio[0].set_value("System Health").run()
    assert not at.exception
    click(at,"Fetch last 24 hours of selected metric")
    assert not at.error
    assert any("Average" in table.value.columns for table in at.dataframe)
