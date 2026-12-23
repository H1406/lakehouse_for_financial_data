from datetime import UTC, date, datetime

from web.market import is_late


def test_weekly_bar_matches_a_hand_calculation(client):
    # Day n has open n, high n+2, low n-0.5, close n+1, volume 10. The 2nd week holds days 6..10.
    week = client.get("/api/bars/TEST?interval=1W").json()["bars"][1]
    assert week == {"time": "2024-01-08", "open": 6, "high": 12, "low": 5.5, "close": 11, "volume": 50}


def test_sma_is_right_at_the_left_edge_of_a_range(client):
    d = client.get("/api/bars/TEST?from=2024-12-02").json()
    assert d["bars"][0]["time"] == d["sma"]["200"][0]["time"] == "2024-12-02"
    n = 241  # 2024-12-02 is the 241st weekday of 2024; closes are 2, 3, ... so the mean of n-199..n closes:
    assert d["bars"][0]["close"] == n + 1
    assert d["sma"]["200"][0]["value"] == sum(i + 1 for i in range(n - 199, n + 1)) / 200


def test_no_sma_before_enough_bars(client):
    d = client.get("/api/bars/TEST").json()
    assert len(d["bars"]) - len(d["sma"]["200"]) == 199 and len(d["bars"]) - len(d["sma"]["20"]) == 19


def test_adjusted_switches_the_columns(client):
    assert client.get("/api/bars/TEST?adjusted=true").json()["bars"][5]["close"] == 1


def test_missing_figures_stay_null_never_zero(client):
    p = client.get("/api/companies/TEST/financials").json()["periods"][0]
    assert p["revenue"] == 5e9 and p["net_income"] is None
    assert "not reported" in client.get("/api/documents/TEST-2024-Q1").json()["markdown"]


def test_unknown_document(client):
    assert client.get("/api/documents/nonsense").status_code == 404
    assert client.get("/documents/TEST-1999-Q1").status_code == 404


def test_late_label_allows_weekends_and_one_missed_day():
    friday = date(2026, 12, 18)
    assert not is_late(friday, datetime(2026, 12, 21, 12, tzinfo=UTC))   # Monday noon: nothing missed
    assert not is_late(friday, datetime(2026, 12, 22, 12, tzinfo=UTC))   # one missed day (could be a holiday)
    assert is_late(friday, datetime(2026, 12, 23, 12, tzinfo=UTC))
    assert is_late(None)
