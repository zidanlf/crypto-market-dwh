{{
    config(
        materialized='incremental',
        unique_key='tick_sk',
        partition_by={'field': 'ts', 'data_type': 'timestamp', 'granularity': 'day'},
        cluster_by=['inst_id']
    )
}}

with ranked as (
    select
        concat(inst_id, '|', cast(unix_seconds(ts) as string)) as tick_sk,
        ts,
        date(ts, 'Asia/Jakarta') as date_wib,
        inst_id,
        cast(last_price as float64) as last_price,
        coalesce(cast(buy_vol_1s as float64), 0.0) as buy_vol_1s,
        coalesce(cast(sell_vol_1s as float64), 0.0) as sell_vol_1s,
        coalesce(cast(sell_usdt_1s as float64), 0.0) as sell_usdt_1s,
        coalesce(cast(trade_count_1s as int64), 0) as trade_count_1s,
        cast(bid_top5_qty as float64) as bid_top5_qty,
        cast(ask_top5_qty as float64) as ask_top5_qty,
        ingested_at,
        row_number() over (
            partition by inst_id, unix_seconds(ts)
            order by ingested_at desc
        ) as rn
    from {{ source('bronze', 'raw_market_ticks_1s') }}
    where ts is not null
      and inst_id is not null
    {% if is_incremental() %}
      and ts >= timestamp_sub(
          coalesce((select max(ts) from {{ this }}), timestamp('2025-01-01')),
          interval 1 hour
      )
    {% endif %}
),

deduped as (
    select * except (rn)
    from ranked
    where rn = 1
)

select
    tick_sk,
    ts,
    date_wib,
    inst_id,
    last_price,
    buy_vol_1s,
    sell_vol_1s,
    sell_usdt_1s,
    trade_count_1s,
    bid_top5_qty,
    ask_top5_qty,
    -- 3-second rolling taker sell USDT for calibrating Orderflow Shield thresholds
    sum(sell_usdt_1s) over (
        partition by inst_id
        order by unix_seconds(ts)
        range between 2 preceding and current row
    ) as sell_usdt_3s,
    ingested_at
from deduped
