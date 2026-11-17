from datetime import timedelta
from pathlib import Path

import pytest

from monitoring.sla import load_sla, parse_duration

CFG = Path(__file__).parents[2] / "config" / "pipeline_sla.yaml"

KS_JOBS = {
    "rag_ingestion", "news_crawl", "telegram_pdf_crawl", "kiwoom_sync", "dart_financials",
    "macro_fetch", "technical_indicators", "market_activity", "risk_metrics", "research_crawl",
    "dart_disclosures", "layer1_summary", "layer2_report", "telegram_digest", "rag_cleanup",
    "dart_corp_code", "sector_refresh", "watch_tickers_refresh", "etf_analysis",
}


def test_load_sla_parses_durations():
    assert parse_duration("30m") == timedelta(minutes=30)
    assert parse_duration("2h") == timedelta(hours=2)
    assert parse_duration("7d") == timedelta(days=7)
    sla = {s.name: s for s in load_sla(CFG)["ks_sheet"]}
    assert sla["rag_ingestion"].period == timedelta(minutes=30)
    assert sla["etf_analysis"].period == timedelta(days=7)


def test_all_ks_sheet_jobs_present():
    assert {s.name for s in load_sla(CFG)["ks_sheet"]} == KS_JOBS
    jm = load_sla(CFG)["job_matcher"]
    assert [(s.name, s.allow_zero) for s in jm] == [("jobmatcher", False)]


@pytest.mark.parametrize("bad", ["", "5", "5x", "h"])
def test_invalid_duration_raises_value_error(bad):
    with pytest.raises(ValueError):
        parse_duration(bad)
