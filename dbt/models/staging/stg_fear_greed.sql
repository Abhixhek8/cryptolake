select
    cast(epoch_ms(ts * 1000) as date)       as index_date,
    cast(value as integer)                  as fear_greed_value,
    value_classification                    as fear_greed_class,
    _ingested_at
from {{ source('raw', 'fear_greed') }}
qualify row_number() over (partition by ts order by _ingested_at desc) = 1
