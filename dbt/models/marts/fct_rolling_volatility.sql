{{ config(
    materialized='incremental',
    unique_key=['ticker', 'trade_date'],
    incremental_strategy='merge',
    on_schema_change='fail'
) }}
{#
  Incremental with two lookbacks:
  - output: rows from the last 90 days are rewritten each run (late corrections, MERGE upsert), or from the
    earliest missing row if that is older: a backfill that lands after the first daily load, or a new ticker.
  - input: windows need history *before* those rows. The z-score compares vol_20d with its trailing
    252 trading days, and vol_20d itself needs 20 returns: ~272 trading days ~ 395 calendar days,
    so read 410 calendar days before the first output row.
#}
{# least() ignores nulls, so an empty table (max is null) starts at the first return. #}
{% set output_start %}
    (select least(
        (select max(trade_date) - 90 from {{ this }}),
        (select min(r.trade_date) from {{ ref('int_daily_returns') }} as r
         left join {{ this }} as t on t.ticker = r.ticker and t.trade_date = r.trade_date
         where t.ticker is null)))
{% endset %}

with returns as (
    select ticker, trade_date, log_return
    from {{ ref('int_daily_returns') }}
    {% if is_incremental() %}
    where trade_date >= {{ output_start }} - 410
    {% endif %}
),

vol as (
    select
        ticker,
        trade_date,
        log_return,
        case when count(log_return) over w20 = 20
             then {{ annualize_vol('stddev_samp(log_return) over w20') }} end as vol_20d,
        case when count(log_return) over w60 = 60
             then {{ annualize_vol('stddev_samp(log_return) over w60') }} end as vol_60d
    from returns
    window
        w20 as (partition by ticker order by trade_date rows between 19 preceding and current row),
        w60 as (partition by ticker order by trade_date rows between 59 preceding and current row)
),

zscore as (
    select
        *,
        avg(vol_20d) over w252 as vol_20d_mean_1y,
        stddev_samp(vol_20d) over w252 as vol_20d_std_1y,
        count(vol_20d) over w252 as n_vol_1y
    from vol
    window w252 as (partition by ticker order by trade_date rows between 251 preceding and current row)
)

select
    ticker,
    trade_date,
    log_return,
    vol_20d,
    vol_60d,
    case when n_vol_1y >= 126 and vol_20d_std_1y > 0
         then (vol_20d - vol_20d_mean_1y) / vol_20d_std_1y end as vol_20d_zscore
from zscore
{% if is_incremental() %}
where trade_date >= {{ output_start }}
{% endif %}
