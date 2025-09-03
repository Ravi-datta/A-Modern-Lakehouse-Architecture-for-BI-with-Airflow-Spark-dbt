{{
  config(
    materialized='view'
  )
}}

with source as (
    select * from {{ source('silver', 'sales') }}
),

renamed as (
    select
        sale_id,
        customer_id,
        product_id,
        sale_amount,
        sale_date,
        channel,
        source,
        ingest_date,
        processed_at
    from source
)

select * from renamed
