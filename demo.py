"""Exercise all three Spark stages with a disposable local Parquet store."""
import json
import os
from pathlib import Path
import shutil
import tempfile
import time

from report import render
from pipeline.ingest import run_ingestion
from pipeline.transform import run_transformation
from pipeline.provision import run_provisioning
from pipeline.utils import get_spark_session


def main():
    started = time.monotonic()
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        shutil.copytree("fixtures", root / "input")
        output = root / "output"
        output.mkdir()
        os.environ["NEDBANK_DEMO_DIR"] = folder
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        spark = get_spark_session()
        try:
            run_ingestion()
            run_transformation()
            run_provisioning()
            report = json.loads((output / "dq_report.json").read_text())
            facts = spark.read.parquet(str(output / "gold/fact_transactions")).collect()
            assert len(facts) == 4 and len({r.transaction_sk for r in facts}) == 4
            assert all(r.transaction_sk is not None for r in facts)
            assert sum(r.customer_sk is not None and r.account_sk is not None for r in facts) == 3
            assert {r.dq_flag for r in facts} == {None, "DATE_FORMAT", "ORPHANED_ACCOUNT"}
            assert sum(r.transaction_timestamp is not None for r in facts) == 3
            report["execution_duration_seconds"] = round(time.monotonic() - started, 2)
            Path("demo-report.json").write_text(json.dumps(report, indent=2))
            render(report)
            print(json.dumps(report, indent=2))
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
