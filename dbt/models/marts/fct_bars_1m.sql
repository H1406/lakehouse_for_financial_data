{{ config(materialized='view') }}
-- Stock and crypto 1-minute bars in one shape. A view: the stream adds rows all session long.
select ticker, 'equity' as asset_class, minute, open, high, low, close, volume::double precision as volume
from {{ ref('stg_equity_bars_1m') }}
union all
select ticker, 'crypto' as asset_class, minute, open, high, low, close, volume
from {{ ref('stg_crypto_bars_1m') }}
