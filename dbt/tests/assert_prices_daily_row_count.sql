-- Every silver price row reaches the fact table. Not dbt_utils.equal_rowcount: it crashes when both tables are empty (CI)
-- and passes when only one is.
select f.n as fact_rows, s.n as silver_rows
from (select count(*) as n from {{ ref('fct_prices_daily') }}) as f
cross join (select count(*) as n from {{ source('lake_silver', 'prices_eod') }}) as s
where f.n <> s.n
