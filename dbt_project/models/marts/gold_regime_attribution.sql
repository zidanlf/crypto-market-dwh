{{
    config(
        materialized='table',
        partition_by={'field': 'date_wib', 'data_type': 'date'},
        cluster_by=['inst_id', 'regime']
    )
}}

-- Daily breakdown of spot trading bot events and risk telemetry per regime.

select
    date_wib,
    inst_id,
    regime,
    event_type,
    count(*) as event_count,
    avg(risk_score) as avg_risk_score,
    max(risk_score) as max_risk_score,
    avg(btc_exposure_pct) as avg_btc_exposure_pct,
    avg(per_order_usdt) as avg_per_order_usdt
from {{ ref('stg_bot_events') }}
group by 1, 2, 3, 4
