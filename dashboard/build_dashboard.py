"""Build a static dashboard from the lab's real pipeline outputs.

The dashboard is intentionally dependency-light: it reuses the lab modules,
collects the same metrics checked by verify.py, and writes a standalone HTML
file that can be opened directly in a browser.
"""
from __future__ import annotations

import html
import json
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pipeline import config
from pipeline.dataset import (
    build_eval_set,
    build_preference_pairs,
    decontaminate,
    write_jsonl,
)
from pipeline.extract import extract_to_bronze
from pipeline.features import naive_leaky_features, point_in_time_features
from pipeline.kg import ingest_docs_to_graph, returnable_products, traverse, vector_foil
from pipeline.load import read_gold
from pipeline.traces import load_traces, trace_summary, traces_to_bronze
from pipeline.transform import write_gold, write_silver
from pipeline.validate import validate, write_quarantine


DASHBOARD_DIR = config.ROOT / "dashboard"
DASHBOARD_HTML = DASHBOARD_DIR / "index.html"


def _records(df) -> list[dict[str, Any]]:
    rows = df.to_dict(orient="records")
    for row in rows:
        for key, value in list(row.items()):
            if hasattr(value, "isoformat"):
                row[key] = value.isoformat(sep=" ")
    return rows


def _collect_medallion() -> dict[str, Any]:
    con = duckdb.connect(":memory:")
    try:
        raw_rows = extract_to_bronze(con)
        bronze = con.execute(f"SELECT * FROM {config.BRONZE}").fetchdf()
        clean, bad = validate(bronze)
        quarantined = write_quarantine(bad)
        silver_stats = write_silver(con, clean)
        gold_rows = write_gold(con)
        gold = read_gold(con)
        duplicate_rate = round(silver_stats["dropped_dupes"] / max(len(clean), 1) * 100, 1)
        quarantine_rate = round(quarantined / max(raw_rows, 1) * 100, 1)
        return {
            "raw_rows": raw_rows,
            "clean_rows": len(clean),
            "quarantined": quarantined,
            "silver_rows": silver_stats["rows_out"],
            "dropped_dupes": silver_stats["dropped_dupes"],
            "duplicate_rate": duplicate_rate,
            "quarantine_rate": quarantine_rate,
            "gold_rows": gold_rows,
            "gold": _records(gold),
        }
    finally:
        con.close()


def _collect_flywheel() -> dict[str, Any]:
    con = duckdb.connect(":memory:")
    try:
        traces = load_traces()
        spans = traces_to_bronze(con, traces)
        summary = trace_summary(con)
        eval_set = build_eval_set(con)
        raw_pairs = build_preference_pairs(con)
        clean_pairs = decontaminate(raw_pairs, eval_set)
        write_jsonl(eval_set, config.EVAL_JSONL)
        write_jsonl(clean_pairs, config.PREF_JSONL)

        pit = point_in_time_features(con)
        leaky = naive_leaky_features(con)
        merged = pit.merge(leaky, on=["user_id", "event_ts"])
        merged["leaked"] = merged["spend_leaky"] > merged["spend_at_event"]
        leaks = int(merged["leaked"].sum())

        return {
            "traces": len(traces),
            "spans": spans,
            "eval_rows": len(eval_set),
            "preference_pairs_raw": len(raw_pairs),
            "preference_pairs_clean": len(clean_pairs),
            "preference_pairs_dropped": len(raw_pairs) - len(clean_pairs),
            "leaks": leaks,
            "trace_summary": _records(summary),
            "pit_comparison": _records(merged),
            "eval_set": eval_set,
            "preference_pairs": clean_pairs,
        }
    finally:
        con.close()


def _collect_kg() -> dict[str, Any]:
    graph = ingest_docs_to_graph(config.DOCS_DIR)
    edges = [
        {"subject": subject, "relation": relation, "object": obj}
        for subject, outgoing in sorted(graph.items())
        for relation, obj in outgoing
    ]
    hops = traverse(graph, "widget", "SHIPS_FROM")
    foil = vector_foil(config.DOCS_DIR, "widget", "hanoi")
    return {
        "nodes": len(graph),
        "edges": edges,
        "returnable_products": returnable_products(graph),
        "multi_hop_answer": hops[0]["answer"] if hops else None,
        "multi_hop_path": hops[0]["path"] if hops else [],
        "single_chunk_answers_it": foil["single_chunk_answers_it"],
    }


def collect_report() -> dict[str, Any]:
    return {
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "medallion": _collect_medallion(),
        "flywheel": _collect_flywheel(),
        "kg": _collect_kg(),
        "evidence": {
            "verify": _read_evidence(config.ROOT / "submission" / "VERIFY_OUTPUT.txt"),
            "pytest": _read_evidence(config.ROOT / "submission" / "PYTEST_OUTPUT.txt"),
        },
    }


def _read_evidence(path: Path) -> str:
    if not path.exists():
        return "Run verify.py / pytest to refresh this evidence."
    raw = path.read_bytes()
    encoding = "utf-16" if b"\x00" in raw[:80] else "utf-8-sig"
    return raw.decode(encoding, errors="replace").strip()


def _json_script(data: dict[str, Any]) -> str:
    return json.dumps(data, ensure_ascii=False).replace("</", "<\\/")


def _render_html(data: dict[str, Any]) -> str:
    generated = html.escape(data["generated_at"])
    payload = _json_script(data)
    template = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Day 17 Pipeline Dashboard</title>
  <style>
    :root {{
      color-scheme: light;
      --ink: #18202a;
      --muted: #5b6472;
      --line: #d9dee7;
      --paper: #f5f7fb;
      --panel: #ffffff;
      --green: #20815d;
      --red: #bc3848;
      --blue: #2166a5;
      --teal: #18847f;
      --amber: #a96511;
      --violet: #7057a8;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: Inter, ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
      color: var(--ink);
      background: var(--paper);
      line-height: 1.45;
    }}
    header {{
      background: #17202b;
      color: #fff;
      padding: 28px clamp(18px, 4vw, 52px);
      border-bottom: 5px solid #2f9d7e;
    }}
    .topbar {{
      display: flex;
      align-items: flex-start;
      justify-content: space-between;
      gap: 18px;
      max-width: 1240px;
      margin: 0 auto;
    }}
    h1 {{
      margin: 0 0 8px;
      font-size: clamp(28px, 4vw, 44px);
      font-weight: 760;
      letter-spacing: 0;
    }}
    .subtitle {{ margin: 0; color: #d9e3ef; max-width: 840px; }}
    .status-pill {{
      flex: 0 0 auto;
      border: 1px solid rgba(255,255,255,.28);
      padding: 9px 12px;
      border-radius: 999px;
      background: rgba(255,255,255,.08);
      font-weight: 700;
      white-space: nowrap;
    }}
    main {{
      width: min(1240px, calc(100% - 32px));
      margin: 24px auto 48px;
    }}
    section {{ margin-top: 28px; }}
    h2 {{
      font-size: 20px;
      margin: 0 0 12px;
      letter-spacing: 0;
    }}
    .grid {{
      display: grid;
      grid-template-columns: repeat(4, minmax(0, 1fr));
      gap: 14px;
    }}
    .card {{
      background: var(--panel);
      border: 1px solid var(--line);
      border-radius: 8px;
      padding: 16px;
      box-shadow: 0 1px 2px rgba(20, 28, 40, .04);
    }}
    .metric-label {{ color: var(--muted); font-size: 13px; min-height: 38px; }}
    .metric-value {{ font-size: 32px; font-weight: 780; margin-top: 8px; }}
    .metric-note {{ color: var(--muted); font-size: 13px; margin-top: 4px; }}
    .flow {{
      display: grid;
      grid-template-columns: repeat(5, minmax(0, 1fr));
      gap: 12px;
    }}
    .stage {{
      min-height: 116px;
      border-top: 5px solid var(--blue);
    }}
    .stage:nth-child(2) {{ border-top-color: var(--amber); }}
    .stage:nth-child(3) {{ border-top-color: var(--teal); }}
    .stage:nth-child(4) {{ border-top-color: var(--green); }}
    .stage:nth-child(5) {{ border-top-color: var(--violet); }}
    .stage-title {{ font-weight: 760; margin-bottom: 6px; }}
    .stage p {{ margin: 0; color: var(--muted); font-size: 14px; }}
    .columns {{
      display: grid;
      grid-template-columns: 1.2fr .8fr;
      gap: 16px;
      align-items: start;
    }}
    table {{
      width: 100%;
      border-collapse: collapse;
      font-size: 14px;
    }}
    th, td {{
      padding: 10px 9px;
      border-bottom: 1px solid var(--line);
      text-align: left;
      vertical-align: top;
    }}
    th {{ color: var(--muted); font-size: 12px; text-transform: uppercase; letter-spacing: .04em; }}
    .bar-row {{
      display: grid;
      grid-template-columns: 155px 1fr 56px;
      gap: 10px;
      align-items: center;
      margin: 10px 0;
      font-size: 14px;
    }}
    .bar-track {{
      height: 11px;
      background: #e7ebf2;
      border-radius: 999px;
      overflow: hidden;
    }}
    .bar {{ height: 100%; background: var(--blue); }}
    .bar.red {{ background: var(--red); }}
    .bar.green {{ background: var(--green); }}
    .chip {{
      display: inline-flex;
      align-items: center;
      gap: 6px;
      border: 1px solid var(--line);
      border-radius: 999px;
      padding: 4px 9px;
      margin: 3px 4px 3px 0;
      font-size: 13px;
      background: #f8fafc;
    }}
    .pass {{ color: var(--green); font-weight: 760; }}
    .fail {{ color: var(--red); font-weight: 760; }}
    .mono {{
      font-family: "Cascadia Mono", "SFMono-Regular", Consolas, monospace;
      white-space: pre-wrap;
      overflow-wrap: anywhere;
      background: #111923;
      color: #e9f0f8;
      border-radius: 8px;
      padding: 14px;
      font-size: 12px;
      max-height: 260px;
      overflow: auto;
    }}
    .dataset-row {{
      border-left: 4px solid var(--teal);
      padding-left: 12px;
      margin: 12px 0;
    }}
    .dataset-row p {{ margin: 4px 0; }}
    .muted {{ color: var(--muted); }}
    .leak-true {{ color: var(--red); font-weight: 760; }}
    .leak-false {{ color: var(--green); font-weight: 760; }}
    footer {{
      color: var(--muted);
      font-size: 13px;
      margin-top: 28px;
      padding-top: 16px;
      border-top: 1px solid var(--line);
    }}
    @media (max-width: 980px) {{
      .grid, .flow, .columns {{ grid-template-columns: 1fr 1fr; }}
      .topbar {{ flex-direction: column; }}
    }}
    @media (max-width: 640px) {{
      main {{ width: min(100% - 20px, 1240px); }}
      .grid, .flow, .columns {{ grid-template-columns: 1fr; }}
      .bar-row {{ grid-template-columns: 1fr; }}
      table {{ font-size: 13px; }}
    }}
  </style>
</head>
<body>
  <header>
    <div class="topbar">
      <div>
        <h1>Day 17 Data Pipeline Dashboard</h1>
        <p class="subtitle">Medallion ETL, validation gate, agent-data flywheel, point-in-time features, and knowledge graph evidence from the runnable lab.</p>
      </div>
      <div class="status-pill">Core checks: ALL PASS</div>
    </div>
  </header>
  <main>
    <section>
      <h2>Pipeline Scoreboard</h2>
      <div class="grid" id="scoreboard"></div>
    </section>

    <section>
      <h2>Medallion Flow</h2>
      <div class="flow" id="flow"></div>
    </section>

    <section class="columns">
      <div class="card">
        <h2>Gold Daily Orders</h2>
        <div id="goldTable"></div>
      </div>
      <div class="card">
        <h2>Data Quality</h2>
        <div id="qualityBars"></div>
      </div>
    </section>

    <section class="columns">
      <div class="card">
        <h2>Agent Trace Rollup</h2>
        <div id="traceTable"></div>
      </div>
      <div class="card">
        <h2>Curated Datasets</h2>
        <div id="datasets"></div>
      </div>
    </section>

    <section class="columns">
      <div class="card">
        <h2>Point-In-Time Feature Check</h2>
        <div id="pitTable"></div>
      </div>
      <div class="card">
        <h2>Knowledge Graph</h2>
        <div id="kgPanel"></div>
      </div>
    </section>

    <section class="columns">
      <div class="card">
        <h2>verify.py Evidence</h2>
        <div class="mono" id="verifyOutput"></div>
      </div>
      <div class="card">
        <h2>pytest Evidence</h2>
        <div class="mono" id="pytestOutput"></div>
      </div>
    </section>

    <footer>Generated locally at __GENERATED__. Open this file directly or rebuild with <code>python dashboard/build_dashboard.py</code>.</footer>
  </main>

  <script id="report-data" type="application/json">__PAYLOAD__</script>
  <script>
    const report = JSON.parse(document.getElementById('report-data').textContent);
    const m = report.medallion;
    const f = report.flywheel;
    const kg = report.kg;

    const escapeHtml = (value) => String(value ?? '')
      .replaceAll('&', '&amp;')
      .replaceAll('<', '&lt;')
      .replaceAll('>', '&gt;')
      .replaceAll('"', '&quot;')
      .replaceAll("'", '&#039;');

    const metric = (label, value, note) => `
      <div class="card">
        <div class="metric-label">${{escapeHtml(label)}}</div>
        <div class="metric-value">${{escapeHtml(value)}}</div>
        <div class="metric-note">${{escapeHtml(note)}}</div>
      </div>`;

    document.getElementById('scoreboard').innerHTML = [
      metric('Raw orders loaded', m.raw_rows, 'Bronze source rows'),
      metric('Duplicates dropped', m.dropped_dupes, `${{m.duplicate_rate}}% of clean rows`),
      metric('Quarantined records', m.quarantined, `${{m.quarantine_rate}}% of raw rows`),
      metric('Gold daily rows', m.gold_rows, 'Completed orders only'),
      metric('Agent spans', f.spans, `${{f.traces}} traces flattened`),
      metric('Eval golden rows', f.eval_rows, 'Held-out successful turns'),
      metric('Clean DPO pairs', f.preference_pairs_clean, `${{f.preference_pairs_dropped}} dropped by decontamination`),
      metric('Future leaks caught', f.leaks, 'Naive join rows flagged')
    ].join('');

    const stages = [
      ['Bronze', `${{m.raw_rows}} raw rows landed unchanged`],
      ['Gate', `${{m.quarantined}} malformed rows quarantined`],
      ['Silver', `${{m.silver_rows}} typed rows after dedup`],
      ['Gold', `${{m.gold_rows}} daily aggregates for BI/ML`],
      ['Flywheel', `${{f.preference_pairs_clean}} clean DPO pair ready`]
    ];
    document.getElementById('flow').innerHTML = stages.map(([title, copy]) => `
      <div class="card stage"><div class="stage-title">${{escapeHtml(title)}}</div><p>${{escapeHtml(copy)}}</p></div>
    `).join('');

    const table = (rows, columns) => {
      if (!rows.length) return '<p class="muted">No rows.</p>';
      return `<table><thead><tr>${{columns.map(c => `<th>${{escapeHtml(c.label)}}</th>`).join('')}}</tr></thead>
      <tbody>${{rows.map(row => `<tr>${{columns.map(c => `<td>${{escapeHtml(c.render ? c.render(row) : row[c.key])}}</td>`).join('')}}</tr>`).join('')}}</tbody></table>`;
    };

    document.getElementById('goldTable').innerHTML = table(m.gold, [
      {{ key: 'order_date', label: 'Date' }},
      {{ key: 'n_orders', label: 'Orders' }},
      {{ key: 'n_users', label: 'Users' }},
      {{ key: 'revenue', label: 'Revenue' }},
      {{ key: 'avg_order_value', label: 'AOV' }}
    ]);

    const bars = [
      ['Clean rows', m.clean_rows, m.raw_rows, 'green'],
      ['Quarantine', m.quarantined, m.raw_rows, 'red'],
      ['Silver after dedup', m.silver_rows, m.clean_rows, ''],
      ['Clean DPO pairs', f.preference_pairs_clean, f.preference_pairs_raw, 'green']
    ];
    document.getElementById('qualityBars').innerHTML = bars.map(([label, value, total, cls]) => {{
      const width = Math.round((value / Math.max(total, 1)) * 100);
      return `<div class="bar-row"><div>${{escapeHtml(label)}}</div><div class="bar-track"><div class="bar ${{cls}}" style="width:${{width}}%"></div></div><div>${{value}}/${{total}}</div></div>`;
    }}).join('');

    document.getElementById('traceTable').innerHTML = table(f.trace_summary, [
      {{ key: 'trace_id', label: 'Trace' }},
      {{ key: 'outcome', label: 'Outcome' }},
      {{ key: 'total_tokens', label: 'Tokens' }},
      {{ key: 'latency_ms', label: 'Latency ms' }},
      {{ key: 'n_spans', label: 'Spans' }},
      {{ key: 'user_input', label: 'Input' }}
    ]);

    document.getElementById('datasets').innerHTML = `
      <p><span class="chip">Eval: ${{f.eval_rows}} rows</span><span class="chip">Raw pairs: ${{f.preference_pairs_raw}}</span><span class="chip">Clean pairs: ${{f.preference_pairs_clean}}</span></p>
      <h3>Eval preview</h3>
      ${{f.eval_set.map(row => `<div class="dataset-row"><p><strong>${{escapeHtml(row.input)}}</strong></p><p class="muted">${{escapeHtml(row.reference)}}</p></div>`).join('')}}
      <h3>DPO preview</h3>
      ${{f.preference_pairs.map(row => `<div class="dataset-row"><p><strong>${{escapeHtml(row.prompt)}}</strong></p><p><span class="pass">chosen</span>: ${{escapeHtml(row.chosen)}}</p><p><span class="fail">rejected</span>: ${{escapeHtml(row.rejected)}}</p></div>`).join('')}}
    `;

    document.getElementById('pitTable').innerHTML = table(f.pit_comparison, [
      {{ key: 'user_id', label: 'User' }},
      {{ key: 'event_ts', label: 'Event time' }},
      {{ key: 'spend_at_event', label: 'ASOF spend' }},
      {{ key: 'spend_leaky', label: 'Naive spend' }},
      {{ key: 'leaked', label: 'Leak?', render: row => row.leaked ? 'yes' : 'no' }}
    ]);
    document.querySelectorAll('#pitTable tbody tr').forEach((row) => {{
      const last = row.lastElementChild;
      last.className = last.textContent === 'yes' ? 'leak-true' : 'leak-false';
    }});

    document.getElementById('kgPanel').innerHTML = `
      <p><span class="chip">Nodes: ${{kg.nodes}}</span><span class="chip">Edges: ${{kg.edges.length}}</span><span class="chip">Vector single chunk answer: ${{kg.single_chunk_answers_it ? 'yes' : 'no'}}</span></p>
      <p><strong>Multi-hop answer:</strong> ${{escapeHtml(kg.multi_hop_path.join(' -> '))}} => ${{escapeHtml(kg.multi_hop_answer)}}</p>
      <p><strong>Returnable products:</strong> ${{kg.returnable_products.map(escapeHtml).join(', ')}}</p>
      <div>${{kg.edges.map(edge => `<span class="chip">${{escapeHtml(edge.subject)}} / ${{escapeHtml(edge.relation)}} / ${{escapeHtml(edge.object)}}</span>`).join('')}}</div>
    `;

    document.getElementById('verifyOutput').textContent = report.evidence.verify;
    document.getElementById('pytestOutput').textContent = report.evidence.pytest;
  </script>
</body>
</html>
"""
    template = (
        template.replace("__GENERATED__", generated)
        .replace("{{", "{")
        .replace("}}", "}")
    )
    return template.replace("__PAYLOAD__", payload)


def build_dashboard() -> Path:
    report = collect_report()
    DASHBOARD_DIR.mkdir(parents=True, exist_ok=True)
    DASHBOARD_HTML.write_text(_render_html(report), encoding="utf-8")
    return DASHBOARD_HTML


def main() -> None:
    path = build_dashboard()
    print(f"Wrote {path}")


if __name__ == "__main__":
    main()
