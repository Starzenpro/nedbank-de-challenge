"""Render the demo's aggregate results as a standalone local page."""
from html import escape
from pathlib import Path


def render(report):
    source = report["source_record_counts"]["transactions_raw"]
    gold = report["gold_layer_record_counts"]
    facts = gold["fact_transactions"]
    issues = report["dq_issues"]
    rows = "".join(
        f'<tr><td>{escape(i["issue_type"])}</td><td>{i["records_affected"]}</td>'
        f'<td>{i["percentage_of_total"]}%</td><td>{escape(i["handling_action"])}</td></tr>'
        for i in sorted(issues, key=lambda x: x["issue_type"])
    )
    cards = "".join(f'<article>{label}<strong>{value}</strong></article>' for label, value in [
        ("Raw transactions", source), ("Duplicate rows removed", source - facts),
        ("Gold transactions", facts), ("Flagged records", sum(i["records_affected"] for i in issues))
    ])
    Path("demo-report.html").write_text(f"""<!doctype html><html lang="en">
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Pipeline quality report</title>
<style>
body{{margin:0;background:#f0f4f1;color:#142f2b;font:17px/1.6 system-ui}}
main{{max-width:1080px;margin:auto;padding:7vh 5%}}
small{{letter-spacing:.16em;font-weight:700;color:#006b53}}
h1{{font-size:clamp(2rem,4vw,3rem);letter-spacing:-.045em;margin:10px 0}}
section{{display:grid;grid-template-columns:repeat(auto-fit,minmax(210px,1fr));gap:16px;margin:32px 0}}
article,aside{{padding:24px;background:white;border-radius:14px;overflow:auto}}
article:first-child{{background:#104839;color:white}}
strong{{display:block;font-size:42px}}h2{{margin-top:0}}
table{{width:100%;border-collapse:collapse}}td,th{{padding:15px;text-align:left;border-bottom:1px solid #d5dfdb}}
th{{background:#edf4ef}}td:last-child{{color:#975200;font-weight:600}}
</style><main><small>SPARK / SYNTHETIC BANKING DATA</small>
<h1>Pipeline quality report</h1>
Bronze → Silver → Gold &nbsp; · &nbsp; Local Parquet run &nbsp; · &nbsp; {report["execution_duration_seconds"]} s
<section>{cards}</section><aside><h2>Records for review</h2>
<table><thead><tr><th>Quality rule</th><th>Rows</th><th>Share of raw input</th><th>Action</th></tr></thead>
<tbody>{rows}</tbody></table><p>Flagged rows remain in the fact table for inspection.</p></aside>
<p>Gold dimensions &nbsp; · &nbsp; {gold["dim_customers"]} customers &nbsp; · &nbsp; {gold["dim_accounts"]} accounts</p>
</main></html>""", encoding="utf-8")
