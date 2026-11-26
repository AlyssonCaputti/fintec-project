with exported_cdi as (

    select * from {{ source('silver_export', 'cdi_daily') }}

),

typed_cdi as (

    select
        cast(rate_date as date) as rate_date,
        cast(daily_rate_pct as decimal(12, 8)) as daily_rate_pct,
        cast(daily_factor as decimal(20, 16)) as daily_factor
    from exported_cdi

)

select * from typed_cdi
