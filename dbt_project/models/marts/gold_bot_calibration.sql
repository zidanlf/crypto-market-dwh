{{
    config(
        materialized='table',
        cluster_by=['inst_id']
    )
}}

-- Slow-loop adaptive calibration parameters consumed by the spot trading bot
-- (exported to `state/dynamic_config.json` with hard safety clamps in Rust).

with orderflow_7d as (
    select
        inst_id,
        approx_quantiles(sell_usdt_3s, 100)[offset(99)] as p99_sell_usdt_3s,
        count(*) as tick_samples_7d
    from {{ ref('stg_market_ticks_1s') }}
    where ts >= timestamp_sub(current_timestamp(), interval 7 day)
      and sell_usdt_3s > 0
    group by inst_id
),

candles_30d as (
    select
        inst_id,
        approx_quantiles(
            sqrt(greatest(
                0.5 * pow(ln(safe_divide(high, low)), 2)
                - (2.0 * ln(2.0) - 1.0) * pow(ln(safe_divide(close, open)), 2),
                0.0
            )),
            100
        )[offset(50)] as median_gk_sigma_15m,
        count(*) as candle_samples_30d
    from {{ source('bronze', 'raw_market_candles_15m') }}
    where ts >= timestamp_sub(current_timestamp(), interval 30 day)
      and open > 0 and high > 0 and low > 0 and close > 0 and high >= low
    group by inst_id
),

instruments as (
    select inst_id from orderflow_7d
    union distinct
    select inst_id from candles_30d
)

select
    i.inst_id,
    current_timestamp() as calibrated_at,
    -- Hard-clamped Orderflow Shield minimum 3s sell threshold ($25k .. $200k, default $50k)
    least(greatest(coalesce(o.p99_sell_usdt_3s, 50000.0), 25000.0), 200000.0) as orderflow_min_sell_usdt,
    -- Hard-clamped HAR-RV volatility targeting baseline (0.20% .. 0.80%, default 0.36%)
    least(greatest(coalesce(c.median_gk_sigma_15m, 0.0036), 0.0020), 0.0080) as v3_vol_target_sigma_15m,
    coalesce(o.tick_samples_7d, 0) as tick_samples_7d,
    coalesce(c.candle_samples_30d, 0) as candle_samples_30d
from instruments i
left join orderflow_7d o using (inst_id)
left join candles_30d c using (inst_id)
