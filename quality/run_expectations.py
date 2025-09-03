"""
Great Expectations Data Quality Suite for Sales Lakehouse
Validates data quality across all layers
"""

import great_expectations as ge
from great_expectations.core.batch import RuntimeBatchRequest
from great_expectations.data_context import BaseDataContext
from great_expectations.data_context.types.resource_identifiers import GeCloudIdentifier
import pandas as pd
import psycopg2
import json
from datetime import datetime

def create_data_context():
    """Create Great Expectations data context"""
    context = ge.data_context.DataContext()
    return context

def validate_sales_data(context):
    """Validate sales data quality"""
    print("Validating sales data...")
    
    # Connect to PostgreSQL
    conn = psycopg2.connect(
        host="postgres",
        database="sales_warehouse",
        user="sales",
        password="sales123"
    )
    
    # Read sales data
    sales_df = pd.read_sql("SELECT * FROM fact_sales LIMIT 1000", conn)
    
    # Create batch request
    batch_request = RuntimeBatchRequest(
        datasource_name="postgres_datasource",
        data_connector_name="default_runtime_data_connector_name",
        data_asset_name="fact_sales",
        runtime_parameters={"batch_data": sales_df},
        batch_identifiers={"default_identifier_name": "default_identifier"}
    )
    
    # Create validator
    validator = context.get_validator(
        batch_request=batch_request,
        expectation_suite_name="sales_suite"
    )
    
    # Define expectations
    validator.expect_column_values_to_not_be_null("sale_id")
    validator.expect_column_values_to_not_be_null("sale_amount")
    validator.expect_column_values_to_be_between("sale_amount", 0, 10000)
    validator.expect_column_values_to_be_in_set("channel", ["web", "store", "mobile"])
    validator.expect_table_row_count_to_be_between(100, 10000)
    
    # Save results
    results = validator.validate()
    print(f"Sales validation results: {results.success}")
    
    return results

def validate_product_data(context):
    """Validate product data quality"""
    print("Validating product data...")
    
    conn = psycopg2.connect(
        host="postgres",
        database="sales_warehouse",
        user="sales",
        password="sales123"
    )
    
    products_df = pd.read_sql("SELECT * FROM dim_product LIMIT 1000", conn)
    
    batch_request = RuntimeBatchRequest(
        datasource_name="postgres_datasource",
        data_connector_name="default_runtime_data_connector_name",
        data_asset_name="dim_product",
        runtime_parameters={"batch_data": products_df},
        batch_identifiers={"default_identifier_name": "default_identifier"}
    )
    
    validator = context.get_validator(
        batch_request=batch_request,
        expectation_suite_name="product_suite"
    )
    
    # Define expectations
    validator.expect_column_values_to_not_be_null("product_id")
    validator.expect_column_values_to_not_be_null("product_name")
    validator.expect_column_values_to_be_between("price", 0, 5000)
    validator.expect_column_values_to_be_in_set("is_active", [True, False])
    
    results = validator.validate()
    print(f"Product validation results: {results.success}")
    
    return results

def validate_customer_data(context):
    """Validate customer data quality"""
    print("Validating customer data...")
    
    conn = psycopg2.connect(
        host="postgres",
        database="sales_warehouse",
        user="sales",
        password="sales123"
    )
    
    customers_df = pd.read_sql("SELECT * FROM dim_customer LIMIT 1000", conn)
    
    batch_request = RuntimeBatchRequest(
        datasource_name="postgres_datasource",
        data_connector_name="default_runtime_data_connector_name",
        data_asset_name="dim_customer",
        runtime_parameters={"batch_data": customers_df},
        batch_identifiers={"default_identifier_name": "default_identifier"}
    )
    
    validator = context.get_validator(
        batch_request=batch_request,
        expectation_suite_name="customer_suite"
    )
    
    # Define expectations
    validator.expect_column_values_to_not_be_null("customer_id")
    validator.expect_column_values_to_not_be_null("email")
    validator.expect_column_values_to_match_regex("email", r"^[^@]+@[^@]+\.[^@]+$")
    validator.expect_column_values_to_be_in_set("segment", ["premium", "regular", "basic"])
    
    results = validator.validate()
    print(f"Customer validation results: {results.success}")
    
    return results

def main():
    """Run all data quality validations"""
    print("Starting data quality validation...")
    
    context = create_data_context()
    
    try:
        # Run validations
        sales_results = validate_sales_data(context)
        product_results = validate_product_data(context)
        customer_results = validate_customer_data(context)
        
        # Check overall success
        all_success = all([
            sales_results.success,
            product_results.success,
            customer_results.success
        ])
        
        if all_success:
            print("All data quality validations passed!")
        else:
            print("Some data quality validations failed!")
            
        # Save validation report
        report = {
            "timestamp": datetime.now().isoformat(),
            "sales_validation": sales_results.success,
            "product_validation": product_results.success,
            "customer_validation": customer_results.success,
            "overall_success": all_success
        }
        
        with open("/data/quality/validation_report.json", "w") as f:
            json.dump(report, f, indent=2)
            
    except Exception as e:
        print(f"Data quality validation failed: {str(e)}")
        raise

if __name__ == "__main__":
    main()
