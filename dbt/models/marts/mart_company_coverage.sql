-- What financial data exists per company: the Companies page and the agent's "Data gaps" section read this.
with periods as (
    select
        ticker,
        fiscal_year || ' ' || fiscal_period as period,
        fiscal_period,
        period_end,
        filed_date,
        has_restatement,
        revenue, operating_income, net_income, eps_diluted, total_assets, total_liabilities, stockholders_equity
    from {{ ref('mart_fact_sheet_inputs') }}
)

select
    ticker,
    count(*) filter (where fiscal_period <> 'FY') as quarters,
    count(*) filter (where fiscal_period = 'FY') as full_years,
    (array_agg(period order by period_end, filed_date))[1] as first_period,
    (array_agg(period order by period_end desc, filed_date desc))[1] as last_period,
    max(filed_date) as latest_filed_date,
    count(*) filter (where has_restatement) as restated_periods,
    -- A figure counts as missing when any period lacks it.
    array_remove(array[
        case when count(revenue) < count(*) then 'revenue' end,
        case when count(operating_income) < count(*) then 'operating_income' end,
        case when count(net_income) < count(*) then 'net_income' end,
        case when count(eps_diluted) < count(*) then 'eps_diluted' end,
        case when count(total_assets) < count(*) then 'total_assets' end,
        case when count(total_liabilities) < count(*) then 'total_liabilities' end,
        case when count(stockholders_equity) < count(*) then 'stockholders_equity' end
    ], null) as missing_figures
from periods
group by ticker
