"""Company analysis agent: report assembly and the source, number and advice checks. No LLM, no database."""

from datetime import date

from agents.analysis.agent import FIGURES, RATIOS, SECTIONS, build, check_text, pack_text
from agents.eval.analysis_eval import judge


def period(doc_id, **over):
    row = dict.fromkeys([*FIGURES, *RATIOS])
    row |= {"doc_id": doc_id, "period_end": date(2026, 7, 26), "filed_date": date(2026, 8, 26), "accession_no": "a",
            "has_restatement": False, "revenue": 96.22e9, "net_margin": 0.6203, "revenue_yoy": -0.031}
    return row | over


PACK = {"company": {"ticker": "NVDA", "name": "NVIDIA Corp.", "sector": "IT", "cik": "0001045810"},
        "quarters": [period("NVDA-2027-Q2")], "years": [period("NVDA-2026-FY", has_restatement=True)],
        "splits": [{"trade_date": date(2024, 6, 10), "split_factor": 10.0}],
        "market": {"as_of": date(2026, 11, 27), "close": 150.49, "return_1m": -0.309, "return_3m": None,
                   "return_1y": None, "vol_20d": 1.275, "vol_60d": None, "vol_20d_zscore": 6.6, "drawdown": -0.371,
                   "max_drawdown_to_date": -0.663}}


def test_true_numbers_pass_in_any_rounding():
    text = ("Revenue was $96.22 billion, or $96.2 billion, down 3.1% [NVDA-2027-Q2]. Net margin 62% [NVDA-2027-Q2]. "
            "Close $150.49, volatility 127.5% [sql].")
    assert check_text(text, PACK, [])[1] == {"ungrounded_citations": [], "uncited_numbers": [],
                                             "unmatched_numbers": [], "advice_removed": 0}


def test_wrong_numbers_and_sources_are_caught():
    _, p = check_text("Revenue was $97.0 billion [NVDA-2027-Q2].\nMargin 64% [NVDA-2099-Q1].\nUp 62.0%.", PACK, [])
    assert p["unmatched_numbers"] == ["$97.0 billion", "64%"]
    assert p["ungrounded_citations"] == ["NVDA-2099-Q1"]
    assert p["uncited_numbers"] == ["Up 62.0%."]


def test_tool_results_count_as_evidence():
    tool_output = '{"doc_id": "AAPL-2026-Q1", "content": "Net margin: 41.7%"}'
    _, p = check_text("Margin 41.7% [AAPL-2026-Q1].", PACK, [tool_output])
    assert not p["unmatched_numbers"] and not p["ungrounded_citations"]


def test_advice_is_removed_but_ordinary_words_are_not():
    text, p = check_text("The company buys back shares. Investors should buy now. It could hold cash.", PACK, [])
    assert text == "The company buys back shares.  It could hold cash." and p["advice_removed"] == 1


def test_report_has_every_section_and_code_made_tables():
    text = "\n".join(f"## {s}\nText." for s in SECTIONS)
    report, missing = build(PACK, text, "overview", None, date(2026, 12, 22))
    assert not missing
    for heading in [*SECTIONS, "Data gaps", "Sources"]:
        assert f"\n## {heading}\n" in report
    assert "| [NVDA-2027-Q2] | 2026-07-26 | $96.22 billion | -3.1% | not reported |" in report
    assert "Net income: not reported in any of the 2 periods shown." in report
    assert "Restated by a later filing (the latest value is used): [NVDA-2026-FY]" in report
    assert "Price data is late" in report and report.rstrip().endswith("Not investment advice.")


def test_missing_sections_are_reported():
    assert build(PACK, "## Summary\nShort.", "overview", None, date(2026, 12, 22))[1] == SECTIONS[1:]


def test_the_model_sees_missing_values_as_not_reported():
    assert '"Net income": "not reported"' in pack_text(PACK)


def test_quality_judge_catches_silent_gaps_and_wrong_numbers():
    row = dict.fromkeys(FIGURES, 1.0) | {"eps_diluted": None}
    pack = {"quarters": [row], "years": []}
    body = "\n".join(f"## {s}\nText." for s in SECTIONS)
    good = {"status": "done", "warnings": [],
            "report_md": body + "\n## Data gaps\n- Diluted EPS: not reported in any."}
    assert judge(good, pack)["passed"]
    assert judge({**good, "report_md": body + "\n## Data gaps\n- None."}, pack)["gaps_not_stated"] == ["Diluted EPS"]
    wrong = {**good, "warnings": [{"kind": "unmatched_numbers", "detail": ["$9 billion"]}]}
    assert not judge(wrong, pack)["checks"]["numbers_match"]
