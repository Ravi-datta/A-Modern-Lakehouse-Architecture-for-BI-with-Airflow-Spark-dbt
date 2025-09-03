{{
  config(
    materialized='table',
    indexes=[
      {'columns': ['customer_id'], 'type': 'btree'},
      {'columns': ['email'], 'type': 'btree'},
      {'columns': ['segment'], 'type': 'btree'}
    ]
  )
}}

with customers as (
    select * from {{ source('silver', 'customers') }}
),

final as (
    select
        customer_id,
        email,
        first_name,
        last_name,
        segment,
        case 
            when segment = 'premium' then 1
            when segment = 'regular' then 2
            else 3
        end as segment_rank,
        case 
            when email like '%@gmail.com' then 'gmail'
            when email like '%@yahoo.com' then 'yahoo'
            when email like '%@outlook.com' then 'outlook'
            else 'other'
        end as email_provider,
        processed_at
    from customers
)

select * from final
