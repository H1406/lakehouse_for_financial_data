"""Quality test of the analysis agent: an Overview report for every company, judged by code (SPEC 6.6.6).
Run it before a release that touches the agent. Costs about 12 x $0.005. The database checks are the same ones the
app shows as warnings; reading reports against the filings stays a human job."""

import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from agents.analysis.agent import ADVICE, FIGURES, SECTIONS, analyze, data_pack
from agents.core.db import query
from agents.retrieval.search import Embedder

OUT = Path("docs/eval/analysis_eval.json")


def judge(report: dict, pack: dict) -> dict:
    """One report -> the pass/fail checks of the spec, plus what failed."""
    md, found = report["report_md"], {w["kind"]: w["detail"] for w in report["warnings"]}
    gaps = md.partition("## Data gaps")[2]
    rows = pack["quarters"] + pack["years"]
    silent = [label for c, (label, _) in FIGURES.items() if any(r[c] is None for r in rows) and label not in gaps]
    checks = {"finished": report["status"] == "done",
              "all_sections": all(f"## {s}" in md for s in SECTIONS) and "missing_sections" not in found,
              "citations_exist": "ungrounded_citations" not in found,
              "numbers_match": "unmatched_numbers" not in found,
              "gaps_stated": not silent,
              "no_advice": not ADVICE.search(md.partition("## Data gaps")[0])}
    return {"passed": all(checks.values()), "checks": checks, "warnings": found, "gaps_not_stated": silent}


def evaluate() -> dict:
    tickers = [r["ticker"] for r in query("agent_ro", "select ticker from marts.mart_company_coverage order by ticker")]
    emb = Embedder()

    def one(ticker: str) -> dict:
        r = analyze(ticker, embedder=emb, log=False)
        return {"ticker": ticker, **judge(r, data_pack(ticker)), "seconds": round(r["seconds"], 1),
                "tokens": r["usage"], "report_md": r["report_md"]}

    with ThreadPoolExecutor(3) as pool:
        rows = list(pool.map(one, tickers))
    secs = sorted(r["seconds"] for r in rows)
    return {"passed": sum(r["passed"] for r in rows), "companies": len(rows), "median_seconds": secs[len(secs) // 2],
            "max_seconds": secs[-1], "reports": rows}


if __name__ == "__main__":
    rep = evaluate()
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(rep, indent=1, default=str))
    print(json.dumps({**rep, "reports": [{k: v for k, v in r.items() if k != "report_md"} for r in rep["reports"]]},
                     indent=1, default=str))
