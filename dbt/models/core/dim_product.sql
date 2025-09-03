{{
  config(
    materialized='table',
    indexes=[
      {'columns': ['product_id'], 'type': 'btree'},
      {'columns': ['category'], 'type': 'btree'},
      {'columns': ['is_active'], 'type': 'btree'}
    ]
  )
}}

with products as (
    select * from {{ source('silver', 'products') }}
),

final as (
    select
        product_id,
        product_name,
        category,
        price,
        is_active,
        case 
            when price < 50 then 'budget'
            when price < 200 then 'mid-range'
            else 'premium'
        end as price_tier,
        case 
            when category in ('electronics', 'computers') then 'technology'
            when category in ('clothing', 'shoes') then 'apparel'
            when category in ('books', 'media') then 'entertainment'
            else 'other'
        end as category_group,
        processed_at
    from products
)

select * from final
