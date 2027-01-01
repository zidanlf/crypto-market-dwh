{{
    config(
        materialized='incremental',
        unique_key='trade_id',
        partition_by={'field': 'ts', 'data_type': 'timestamp', 'granularity': 'day'},
        cluster_by=['inst_id', 'side']
    )
}}

with ranked as (
    select
        trade_id,
        ord_id,
        cl_ord_id,
        ts,
        date(ts, 'Asia/Jakarta') as date_wib,
        inst_id,
        lower(side) as side,
        cast(fill_px as float64) as fill_px,
        cast(fill_sz as float64) as fill_sz,
        cast(fill_px as float64) * cast(fill_sz as float64) as notional_usdt,
        abs(coalesce(cast(fee as float64), 0.0)) as fee_abs,
        upper(coalesce(fee_ccy, '')) as fee_ccy,
        case
            when upper(coalesce(fee_ccy, '')) = 'USDT' then abs(coalesce(cast(fee as float64), 0.0))
            else abs(coalesce(cast(fee as float64), 0.0)) * cast(fill_px as float64)
        end as fee_usdt_equiv,
        upper(coalesce(exec_type, 'M')) as exec_type,
        ingested_at,
        row_number() over (
            partition by trade_id
            order by ingested_at desc
        ) as rn
    from {{ source('bronze', 'raw_trade_fills') }}
    where trade_id is not null
      and ts is not null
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
