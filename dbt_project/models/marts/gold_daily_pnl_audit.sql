{{
    config(
        materialized='table',
        partition_by={'field': 'date_wib', 'data_type': 'date'},
        cluster_by=['inst_id']
    )
}}

-- Daily WIB trade execution & fee audit sourced directly from official exchange fills.

select
    date_wib,
    inst_id,
    count(*) as total_fills,
    countif(side = 'buy') as buy_fills,
    countif(side = 'sell') as sell_fills,
    countif(exec_type = 'M') as maker_fills,
    countif(exec_type = 'T') as taker_fills,
    safe_divide(countif(exec_type = 'M'), count(*)) as maker_ratio,
    sum(case when side = 'buy' then notional_usdt else 0.0 end) as buy_notional_usdt,
    sum(case when side = 'sell' then notional_usdt else 0.0 end) as sell_notional_usdt,
    sum(fee_usdt_equiv) as total_fees_usdt,
    safe_divide(sum(fee_usdt_equiv), sum(notional_usdt)) as effective_fee_rate
from {{ ref('stg_trade_fills') }}
group by 1, 2
