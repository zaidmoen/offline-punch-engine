"""Turn load/results/*.json into the markdown table used in docs/performance-benchmarks.md."""
import json
import sys
from pathlib import Path

folder = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).parent / "results"

rows = []
for p in sorted(folder.glob("*.json"), key=lambda p: p.stat().st_mtime):
    r = json.loads(p.read_text())
    if not isinstance(r, dict) or "scenario" not in r:
        continue
    c, lat, cfg = r["correctness"], r["request_latency_ms"], r["config"]
    api = r["server_resources"].get("punchclock-poc-api-1", {})
    rows.append(f"| {r['scenario']} | {cfg['devices']}x{cfg['punches']} @ {cfg['locations']} loc, batch {cfg['batch']} | "
                f"{'yes' if c['every_op_exactly_once_gap_free'] and not c['journal_feeds_with_gaps'] else '**NO**'} | "
                f"{r['throughput_ops_per_second']} | {lat['p50']} / {lat['p95']} / {lat['p99']} | {r['drain_seconds']['max']} | "
                f"{r['retry_amplification']} | {r['server_contention_retries']:.0f} | {r['http_429']}/{r['http_503']} | "
                f"{api.get('cpu_percent_max', 'n/a')} |")
print("| Scenario | Load | Exactly-once, gap-free | Ops/s | Push latency ms p50/p95/p99 | Drain max s | Req. amplification | Server contention retries | 429/503 | API CPU max % |")
print("|---|---|---|---|---|---|---|---|---|---|")
print("\n".join(rows))
