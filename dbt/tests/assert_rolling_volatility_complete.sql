-- The incremental mart must hold every trading day of its source, also after a late backfill.
select r.ticker, r.trade_date
from {{ ref('int_daily_returns') }} as r
left join {{ ref('fct_rolling_volatility') }} as v on v.ticker = r.ticker and v.trade_date = r.trade_date
where v.ticker is null
