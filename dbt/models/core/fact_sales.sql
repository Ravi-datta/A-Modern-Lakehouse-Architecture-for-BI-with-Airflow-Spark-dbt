{{
  config(
    materialized='table',
    indexes=[
      {'columns': ['sale_date'], 'type': 'btree'},
      {'columns': ['customer_id'], 'type': 'btree'},
      {'columns': ['product_id'], 'type': 'btree'},
      {'columns': ['channel'], 'type': 'btree'}
    ]
  )
}}

with sales as (
    select * from {{ ref('stg_sales') }}
),

final as (
    select
        sale_id,
        customer_id,
        product_id,
        sale_amount,
        sale_date,
        channel,
        extract(year from sale_date) as sale_year,
        extract(month from sale_date) as sale_month,
        extract(day from sale_date) as sale_day,
        extract(dow from sale_date) as sale_day_of_week,
        case 
            when extract(dow from sale_date) in (0, 6) then 'weekend'
            else 'weekday'
        end as sale_day_type,
        case 
            when extract(month from sale_date) in (12, 1, 2) then 'winter'
            when extract(month from sale_date) in (3, 4, 5) then 'spring'
            when extract(month from sale_date) in (6, 7, 8) then 'summer'
            else 'fall'
        end as sale_season,
        processed_at
    from sales
)

select * from final
