{{ config(indexes=[{'columns': ['ticker', 'trade_date'], 'unique': true}]) }}
-- Daily candles. open/high/low/close are split-adjusted at the source; the adj_* columns also remove dividends,
-- by scaling the whole candle with the day's adj_close / close.
select
    ticker,
    trade_date,
    open,
    high,
    low,
    close,
    open * adj_close / close as adj_open,
    high * adj_close / close as adj_high,
    low * adj_close / close as adj_low,
    adj_close,
    volume,
    div_cash,
    split_factor
from {{ ref('stg_prices_eod') }}
