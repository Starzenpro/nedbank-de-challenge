# Banking data quality with Apache Spark

**[Try the live demo ↗](https://starzenpro.github.io/Starzenpro/#banking)** · No sign-in or installation required.

Repair an orphaned account and an invalid date, then rerun the quality checks. The browser edition runs in JavaScript with sample data. Follow the local instructions below for the full application.

Trace synthetic transactions through three Spark stages. The pipeline preserves raw inputs, removes duplicates, flags quality problems and joins accounts and customers into a dimensional model.

![Quality report with five source rows, four transactions and two flagged records](docs/demo.jpg)

## Run locally

Install Java 17 and confirm `java -version` works. The demo uses local Parquet storage and two Spark worker threads. Run these commands from the repository root in a Bash terminal with Python 3.12.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python demo.py
```

Open **demo-report.html** in your browser. The same aggregate results are available in **demo-report.json**. Each run uses temporary storage and replaces these two local reports.

## Follow the records

| Stage | Transformation | Expected demo result |
| --- | --- | --- |
| [Bronze](pipeline/ingest.py) | Read CSV and JSON Lines and add source and ingestion metadata. | 2 customers, 2 accounts, 5 transactions |
| [Silver](pipeline/transform.py) | Deduplicate IDs, standardize currency and parse dates. | 4 transactions including one invalid date and one unknown account |
| [Gold](pipeline/provision.py) | Join customer and account keys and build a transaction fact table. | 2 dimensions and 4 facts, including both flagged rows |

The report expresses each issue as a share of the five original transaction rows. The [demo](demo.py) checks unique transaction keys, linked dimensions, timestamps and both expected flags. The fixture is fictional and independent of any bank’s systems.

## Storage modes

The default demo runs the same transformations with Parquet so that no external Delta JAR download is needed. For the separate Delta Lake path, provide the three input files matching [the fixtures](fixtures/) at the locations in [the configuration](config/pipeline_config.yaml). Run `python -m pipeline.run_all` with `NEDBANK_DEMO_DIR` unset. This path needs compatible Delta dependencies, Maven access and dedicated writable output directories. Stage writes use overwrite mode. Only use disposable data.
