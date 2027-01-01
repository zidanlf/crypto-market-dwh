{{
    config(
        materialized='incremental',
        unique_key='event_sk',
        partition_by={'field': 'ts', 'data_type': 'timestamp', 'granularity': 'day'},
        cluster_by=['inst_id', 'event_type']
    )
}}

with ranked as (
    select
        to_hex(md5(concat(
            inst_id, '|', cast(ts as string), '|', event_type, '|', coalesce(message, '')
        ))) as event_sk,
        ts,
        date(ts, 'Asia/Jakarta') as date_wib,
        inst_id,
        upper(coalesce(level, 'INFO')) as level,
        target,
        event_type,
        coalesce(regime, 'UNKNOWN') as regime,
        cast(risk_score as float64) as risk_score,
        cast(price as float64) as price,
        cast(btc_exposure_pct as float64) as btc_exposure_pct,
        cast(per_order_usdt as float64) as per_order_usdt,
        message,
        ingested_at,
        row_number() over (
            partition by inst_id, ts, event_type, coalesce(message, '')
            order by ingested_at desc
        ) as rn
    from {{ source('bronze', 'raw_bot_events') }}
    where ts is not null
      and event_type is not null
    {% if is_incremental() %}
      and ts >= timestamp_sub(
          coalesce((select max(ts) from {{ this }}), timestamp('2025-01-01')),
          interval 2 day
      )
    {% endif %}
)

select * except (rn)
from ranked
where rn = 1
