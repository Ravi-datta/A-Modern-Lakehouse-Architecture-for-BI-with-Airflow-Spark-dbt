{{
  config(
    materialized='table',
    indexes=[
      {'columns': ['sale_date'], 'type': 'btree'},
      {'columns': ['channel'], 'type': 'btree'}
    ]
  )
}}

with sales as (
    select * from {{ ref('fact_sales') }}
),

daily_sales_by_channel as (
    select
        sale_date,
        channel,
        count(*) as transaction_count,
        sum(sale_amount) as total_revenue,
        avg(sale_amount) as avg_transaction_value,
        min(sale_amount) as min_transaction_value,
        max(sale_amount) as max_transaction_value,
        count(distinct customer_id) as unique_customers,
        count(distinct product_id) as unique_products
    from sales
    group by sale_date, channel
),

final as (
    select
        sale_date,
        channel,
        transaction_count,
        total_revenue,
        avg_transaction_value,
        min_transaction_value,
        max_transaction_value,
        unique_customers,
        unique_products,
        -- Rolling 7-day metrics
        avg(total_revenue) over (
            partition by channel 
            order by sale_date 
            rows between 6 preceding and current row
        ) as rolling_7d_revenue,
        avg(transaction_count) over (
            partition by channel 
            order by sale_date 
            rows between 6 preceding and current row
        ) as rolling_7d_transactions
    from daily_sales_by_channel
)

select * from final
