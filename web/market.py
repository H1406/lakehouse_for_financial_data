"""Read-only queries behind the chart, watchlist, companies and documents. SQL does the maths."""

from datetime import UTC, date, datetime, timedelta

from agents.retrieval.documents import fact_sheet
from web import db

MAX_BARS = 5000
DAILY = {"1D": "day", "1W": "week", "1M": "month"}
INTRADAY = {"1m": "1 minute", "5m": "5 minutes", "15m": "15 minutes", "1h": "1 hour"}
SMA = (20, 50, 200)
FIGURES = ["revenue", "operating_income", "net_income", "eps_diluted", "total_assets", "total_liabilities",
           "stockholders_equity"]
RATIOS = ["revenue_qoq", "revenue_yoy", "net_income_yoy", "net_margin", "operating_margin", "debt_to_equity"]


def company(ticker: str) -> dict | None:
    return db.one("select ticker, name, sector, asset_class, cik from marts.dim_company where ticker = %s", (ticker,))


def is_late(as_of: date | None, now: datetime | None = None) -> bool:
    """More than one trading day behind the last daily load (weekdays, 23:30 UTC). A market holiday counts as one
    missed day, which the one-day allowance absorbs."""
    if as_of is None:
        return True
    now = now or datetime.now(UTC)
    expected = now.date() if (now.hour, now.minute) >= (23, 30) else now.date() - timedelta(days=1)
    missed = sum(1 for i in range(1, (expected - as_of).days + 1) if (as_of + timedelta(days=i)).weekday() < 5)
    return missed > 1


def symbols() -> list[dict]:
    """Watchlist: last close and change against the previous close (crypto: the previous UTC day's last bar)."""
    out = db.rows("""
        select c.ticker, c.name, c.asset_class, p.close as last, p.close / p.prev - 1 as change, p.as_of,
               exists (select 1 from marts.fct_bars_1m b where b.ticker = c.ticker) as intraday
        from marts.dim_company c
        left join lateral (
            select close, as_of, prev from (
                select close, trade_date::text as as_of, lead(close) over (order by trade_date desc) as prev, trade_date
                from marts.fct_prices_daily where ticker = c.ticker order by trade_date desc limit 2) d
            where c.asset_class = 'equity'
            union all
            select l.close, to_char(l.minute at time zone 'UTC', 'YYYY-MM-DD HH24:MI "UTC"'), y.close
            from (select close, minute from marts.fct_bars_1m where ticker = c.ticker order by minute desc limit 1) l
            left join lateral (select close from marts.fct_bars_1m where ticker = c.ticker
                and minute < date_trunc('day', l.minute, 'UTC') order by minute desc limit 1) y on true
            where c.asset_class = 'crypto'
            limit 1
        ) p on true
        order by c.asset_class desc, c.ticker""")
    for r in out:
        daily = list(DAILY) if r["asset_class"] == "equity" else []
        r["intervals"] = (list(INTRADAY) if r.pop("intraday") else []) + daily
    return out


def bars(ticker: str, interval: str, start: date | None, end: date | None, adjusted: bool) -> dict:
    asset = company(ticker)["asset_class"]
    if interval in DAILY:
        o, h, lo, c = (f"adj_{x}" for x in ("open", "high", "low", "close")) if adjusted else (
            "open", "high", "low", "close")
        tz = "America/New_York"
        # The current week or month is still open while its end lies ahead.
        source = f"""select date_trunc('{DAILY[interval]}', trade_date)::date as t, trade_date as at,
                            {o} as open, {h} as high, {lo} as low, {c} as close, volume
                     from marts.fct_prices_daily where ticker = %(ticker)s"""
        time, bound = "t::text", "t"
    else:
        # Stock bars are cut on the exchange's clock from the 09:30 open, crypto on UTC. `time` is that local clock
        # written as an epoch, because the chart library has no time zones and prints UTC.
        tz = "America/New_York" if asset == "equity" else "UTC"
        origin = "2000-01-03 09:30" if asset == "equity" else "2000-01-03 00:00"
        source = f"""select date_bin('{INTRADAY[interval]}', minute at time zone '{tz}', timestamp '{origin}') as t,
                            minute as at, open, high, low, close, volume
                     from marts.fct_bars_1m where ticker = %(ticker)s"""
        time, bound = "extract(epoch from t)::bigint", "t::date"
    # Averages are computed over the full history BEFORE the range is cut, so the left edge is right.
    sma = ", ".join(f"case when row_number() over w >= {n} then avg(close) over (order by t rows between {n - 1} "
                    f"preceding and current row) end as sma{n}" for n in SMA)
    data = db.rows(f"""
        with src as ({source}),
        bar as (select t, (array_agg(open order by at))[1] as open, max(high) as high, min(low) as low,
                       (array_agg(close order by at desc))[1] as close, sum(volume) as volume, max(at) as last_at
                from src group by t),
        s as (select *, {sma} from bar window w as (order by t))
        select {time} as time, open, high, low, close, volume::double precision as volume, last_at::text as last_at,
               {', '.join(f'sma{n}' for n in SMA)}
        from s where (%(start)s::date is null or {bound} >= %(start)s) and (%(end)s::date is null or {bound} <= %(end)s)
        order by t desc limit {MAX_BARS}""", {"ticker": ticker, "start": start, "end": end})[::-1]
    as_of = data[-1]["last_at"] if data else None
    last_day = db.one("select max(trade_date) as d from marts.fct_prices_daily where ticker = %s", (ticker,))["d"]
    today = date.today()
    open_period = interval in ("1W", "1M") and bool(data) and data[-1]["time"] >= str(
        today - timedelta(days=today.weekday()) if interval == "1W" else today.replace(day=1))
    return {
        "ticker": ticker, "interval": interval, "timezone": tz, "as_of": as_of, "adjusted": adjusted,
        "late": asset == "equity" and interval in DAILY and is_late(last_day), "last_bar_unfinished": open_period,
        "bars": [{k: b[k] for k in ("time", "open", "high", "low", "close", "volume")} for b in data],
        "sma": {str(n): [{"time": b["time"], "value": b[f"sma{n}"]} for b in data if b[f"sma{n}"] is not None]
                for n in SMA},
    }


def pane(ticker: str, name: str) -> dict:
    cols, table = {"volatility": (["vol_20d", "vol_60d"], "fct_rolling_volatility"),
                   "drawdown": (["drawdown"], "fct_drawdown")}[name]
    data = db.rows(f"select trade_date::text as time, {', '.join(cols)} from marts.{table} "
                   "where ticker = %s order by trade_date", (ticker,))
    return {"ticker": ticker, "name": name,
            "series": {c: [{"time": r["time"], "value": r[c]} for r in data if r[c] is not None] for c in cols}}


def events(ticker: str) -> list[dict]:
    return db.rows("""
        select filed_date::text as time, 'F' as kind, 'Filed FY' || fiscal_year || ' ' || fiscal_period as text,
               ticker || '-' || fiscal_year || '-' || fiscal_period as doc_id
        from marts.mart_fact_sheet_inputs where ticker = %(t)s
        union all
        select trade_date::text, 'D', 'Dividend $' || round(div_cash::numeric, 4), null
        from marts.fct_prices_daily where ticker = %(t)s and div_cash > 0
        union all
        select trade_date::text, 'S', split_factor || '-for-1 split', null
        from marts.fct_prices_daily where ticker = %(t)s and split_factor <> 1
        union all
        select trade_date::text, 'V', 'Volatility z-score ' || round(vol_20d_zscore::numeric, 1), null
        from (select trade_date, vol_20d_zscore, lag(vol_20d_zscore) over (order by trade_date) as prev
              from marts.fct_rolling_volatility where ticker = %(t)s) v
        where vol_20d_zscore > 3 and coalesce(prev, 0) <= 3  -- the day it starts, not every day it lasts
        order by 1""", {"t": ticker})


def companies() -> list[dict]:
    """Every company with financials. A query, not a list: a newly loaded company appears by itself."""
    return db.rows("""
        select c.ticker, c.name, c.sector, v.quarters, v.full_years, v.first_period, v.last_period, v.missing_figures,
               v.restated_periods, f.period_end::text, f.filed_date::text, f.revenue, f.revenue_yoy, f.net_margin,
               r.vol_20d, a.id as report_id, a.created_at::text as report_at
        from marts.mart_company_coverage v
        join marts.dim_company c on c.ticker = v.ticker
        join lateral (select * from marts.mart_fact_sheet_inputs m where m.ticker = v.ticker
                      order by period_end desc, filed_date desc limit 1) f on true
        left join lateral (select vol_20d from marts.fct_rolling_volatility w where w.ticker = v.ticker
                           order by trade_date desc limit 1) r on true
        left join lateral (select id, created_at from app.analyses x where x.ticker = v.ticker
                           and status in ('done', 'incomplete') order by created_at desc limit 1) a on true
        order by c.name""")


def financials(ticker: str, view: str) -> dict:
    annual = view == "annual"
    data = db.rows(f"""
        select ticker || '-' || fiscal_year || '-' || fiscal_period as doc_id, cik, accession_no,
               'FY' || fiscal_year || case when fiscal_period = 'FY' then '' else ' ' || fiscal_period end as period,
               period_end::text, filed_date::text, has_restatement, {', '.join(FIGURES + RATIOS)}
        from marts.mart_fact_sheet_inputs where ticker = %s and (fiscal_period = 'FY') = %s
        order by period_end desc limit %s""", (ticker, annual, 5 if annual else 8))
    for r in data:
        r["filing_url"] = (f"https://www.sec.gov/Archives/edgar/data/{int(r.pop('cik'))}/"
                           f"{r['accession_no'].replace('-', '')}/{r['accession_no']}-index.htm")
    oldest = min((r["filed_date"] for r in data), default=None)
    splits = db.rows("select trade_date::text as day, split_factor from marts.fct_prices_daily where ticker = %s "
                     "and split_factor <> 1 and trade_date > %s", (ticker, oldest)) if oldest else []
    return {"ticker": ticker, "view": view, "periods": data,
            "notes": [f"Diluted EPS is as filed: periods filed before the {s['split_factor']:g}-for-1 split of "
                      f"{s['day']} are not comparable with later ones." for s in splits]}


def document(doc_id: str) -> dict | None:
    """One fact sheet, rendered by the same template the agent's index uses, so both show the same text."""
    try:
        ticker, year, period = doc_id.split("-")
        row = db.one("select * from marts.mart_fact_sheet_inputs where ticker = %s and fiscal_year = %s "
                     "and fiscal_period = %s", (ticker, int(year), period))
    except ValueError:
        return None
    if not row:
        return None
    doc = fact_sheet(row)
    return {"doc_id": doc.doc_id, "title": doc.title, "markdown": doc.text, **doc.metadata}
