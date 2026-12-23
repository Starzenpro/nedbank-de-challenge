"""Run the real Spark stages in a disposable workspace with a bounded JVM."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]


@st.cache_resource
def worker_lock():
    return threading.Lock()


def run_job(repair_account, repair_date):
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        for name in ("pipeline", "config", "fixtures"):
            shutil.copytree(ROOT / name, root / name)
        tx = root / "fixtures/transactions.jsonl"
        rows = [json.loads(row) for row in tx.read_text().splitlines()]
        for row in rows:
            if repair_account and row["transaction_id"] == "t2":
                row["account_id"] = "acc_001"
            if repair_date and row["transaction_id"] == "t3":
                row["transaction_date"] = "2025-01-04"
        tx.write_text("".join(json.dumps(r)+"\n" for r in rows))
        (root / "output").mkdir()
        env = dict(os.environ, NEDBANK_DEMO_DIR=folder, SPARK_LOCAL_IP="127.0.0.1",
                   PYSPARK_PYTHON=sys.executable, PYSPARK_SUBMIT_ARGS="--driver-memory 512m --conf spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=2 pyspark-shell")
        shutil.copytree(root / "fixtures", root / "input")
        subprocess.run([sys.executable, "-m", "pipeline.run_all"], cwd=root, env=env,
                       timeout=240, check=True)
        return json.loads((root / "output/dq_report.json").read_text())


st.set_page_config(page_title="Banking data quality")
st.caption("KATLEHO KING TSILETE   /   SERVER DEMO")
st.title("Banking data quality")
st.write("Run the Bronze, Silver and Gold stages on Apache Spark with temporary Parquet storage. Compare the original five transactions with a corrected batch.")
account = st.checkbox("Link the orphaned transaction to acc_001")
date = st.checkbox("Repair the malformed transaction date")
if st.button("Run Spark pipeline", type="primary"):
    lock = worker_lock()
    if not lock.acquire(blocking=False):
        st.warning("A Spark job is running. Please retry in a minute.")
    else:
        try:
            with st.spinner("Executing all three stages. This can take a minute."):
                st.session_state.last = (account, date, run_job(account, date))
        finally:
            lock.release()
if "last" in st.session_state and st.session_state.last[:2] == (account, date):
    report = st.session_state.last[2]
    a,b,c = st.columns(3)
    a.metric("Source rows", report["source_record_counts"]["transactions_raw"])
    b.metric("Gold transactions", report["gold_layer_record_counts"]["fact_transactions"])
    c.metric("Flagged", sum(i["records_affected"] for i in report["dq_issues"]))
    if report["dq_issues"]:
        st.dataframe(report["dq_issues"])
    else:
        st.success("No quality issues found.")
    st.json(report["gold_layer_record_counts"])
