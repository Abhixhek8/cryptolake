-- Cast, rename and de-duplicate raw candles. Overlapping extractions re-read the last day on
-- purpose, so we keep only the most recently ingested copy of each (symbol, day).
with deduped as (
    select *
    from {{ source('raw', 'binance_klines') }}
    qualify row_number() over (
        partition by symbol, open_time order by _ingested_at desc, _source_file desc
    ) = 1
)

select
    cast(epoch_ms(d.open_time) as date)                 as price_date,
    c.ticker                                            as ticker,
    d.symbol                                            as binance_symbol,
    cast(d.open as double)                              as open,
    cast(d.high as double)                              as high,
    cast(d.low as double)                               as low,
    cast(d.close as double)                             as close,
    cast(d.volume as double)                            as volume,
    cast(d.quote_volume as double)                      as quote_volume,
    d.trade_count                                       as trade_count,
    cast(d.taker_buy_base_volume as double)             as taker_buy_base_volume,
    cast(d.taker_buy_quote_volume as double)            as taker_buy_quote_volume,
    d._ingested_at                                      as _ingested_at
from deduped d
left join {{ ref('coin_reference') }} c on c.binance_symbol = d.symbol
