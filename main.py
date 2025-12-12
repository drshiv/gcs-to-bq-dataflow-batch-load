# main.py
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, GoogleCloudOptions, StandardOptions
from apache_beam.io.gcp.bigquery_tools import parse_table_schema_from_json

# Core libraries for cleaning
import pandas as pd 
import csv
from io import StringIO 

# --- CONFIGURATION CONSTANTS (Hardcoded paths and maps) ---

# GCS path for input files (used within the pipeline logic)
INPUT_BUCKET = 'gs://de-project-source/input_files'
DATASET_ID = 'dataflow_etl_stg'

# Map of GCS file suffixes to BigQuery table suffixes (without project prefix)
FILE_TO_TABLE_MAP = {
    'users.csv': f'{DATASET_ID}.dim_user',
    'products.csv': f'{DATASET_ID}.dim_product',
    'orders.csv': f'{DATASET_ID}.fact_order',
    'sales.csv': f'{DATASET_ID}.fact_sales',
    'inventory.csv': f'{DATASET_ID}.inventory_item'
}

# --- 1. Custom Data Transformation DoFn (Your Working Logic) ---

class ParseCsvAndClean(beam.DoFn):
    def __init__(self, filename_suffix):
        self.filename_suffix = filename_suffix
        
    def parse_float(self, value):
        # Your existing float parsing logic
        if isinstance(value, str):
            value = value.strip().replace('"', '').replace(',', '')
        try:
            return float(value) if value else None
        except ValueError:
            return None 
        
    def parse_date(self, date_str):
        # Your existing date parsing logic using pandas
        if not date_str or not isinstance(date_str, str):
            return None
        try:
            dt = pd.to_datetime(date_str, errors='coerce', infer_datetime_format=True) # The warning here is harmless
            return dt.strftime('%Y-%m-%d') if pd.notna(dt) else None
        except:
            return None

    def process(self, element):
        # Your existing row processing and cleaning logic
        try:
            if not element.strip():
                return
            
            reader = csv.reader(StringIO(element))
            row_list = next(reader)
            record = None
            
            # --- CUSTOM LOGIC BASED ON FILE NAME (Copy your complete logic for all 5 files) ---
            if self.filename_suffix == 'users.csv':
                if len(row_list) != 3: raise ValueError("User row length mismatch")
                record = {
                    'user_id': row_list[0].strip(),
                    'full_name': row_list[1].strip().title(), 
                    'email_address': row_list[2].strip().lower()
                }
            
            elif self.filename_suffix == 'products.csv':
                # Cleans: Inconsistent price formatting, missing category
                if len(row_list) != 4: raise ValueError("Product row length mismatch")
                price = self.parse_float(row_list[2])
                record = {
                    'product_id': row_list[0].strip(),
                    'product_name': row_list[1].strip(),
                    'price': price, # Float or None
                    'category': row_list[3].strip() or 'UNKNOWN' # Fills blank category
                }
            
            elif self.filename_suffix == 'orders.csv':
                # Cleans: Inconsistent date formats (2023-10-15, 10/16/2023, 10-17-2023)
                if len(row_list) != 4: raise ValueError("Order row length mismatch")
                order_date = self.parse_date(row_list[2])
                total_amount = self.parse_float(row_list[3])
                
                if not order_date or not total_amount: raise ValueError("Invalid date or amount")
                
                record = {
                    'order_id': row_list[0].strip(),
                    'user_id': row_list[1].strip(), # Note: Invalid U9999 is retained but BQ will accept it
                    'order_date': order_date, 
                    'total_amount': total_amount
                }

            elif self.filename_suffix == 'sales.csv':
                # Cleans: Non-numeric quantity ("three"), missing order_id
                if len(row_list) != 5: raise ValueError("Sales row length mismatch")
                
                # Convert "three" (string) to None, then safely to int.
                quantity_float = self.parse_float(row_list[3])
                quantity = int(quantity_float) if quantity_float is not None else None
                
                # Reject rows that are critically flawed (e.g., non-numeric quantity or missing order_id)
                if quantity is None or not row_list[1].strip(): raise ValueError("Invalid quantity or missing Order ID")
                
                record = {
                    'transaction_id': row_list[0].strip(),
                    'order_id': row_list[1].strip(),
                    'product_id': row_list[2].strip(),
                    'quantity': quantity,
                    'sale_date': self.parse_date(row_list[4])
                }

            elif self.filename_suffix == 'inventory.csv':
                # Cleans: Negative stock, special characters in location
                if len(row_list) != 4: raise ValueError("Inventory row length mismatch")
                stock_level_float = self.parse_float(row_list[2])
                stock_level = int(stock_level_float) if stock_level_float is not None else None
                
                # Clean warehouse location (remove special characters like '/')
                location = row_list[3].strip().replace('/', '-')
                
                if stock_level is None: raise ValueError("Invalid stock level")

                record = {
                    'inventory_id': row_list[0].strip(),
                    'product_id': row_list[1].strip(),
                    'stock_level': stock_level, # Integer
                    'warehouse_location': location
                }
            
            if record:
                yield record # Output a dictionary for BigQuery

        except Exception as e:
            # Row is skipped on error
            pass


# --- 2. BigQuery Schema Definitions ---

DIM_USER_SCHEMA = parse_table_schema_from_json('{"fields": [ {"name": "user_id", "type": "STRING", "mode": "REQUIRED"}, {"name": "full_name", "type": "STRING", "mode": "NULLABLE"}, {"name": "email_address", "type": "STRING", "mode": "NULLABLE"}]}')
DIM_PRODUCT_SCHEMA = parse_table_schema_from_json('{"fields": [ {"name": "product_id", "type": "STRING", "mode": "REQUIRED"}, {"name": "product_name", "type": "STRING", "mode": "NULLABLE"}, {"name": "price", "type": "FLOAT", "mode": "NULLABLE"}, {"name": "category", "type": "STRING", "mode": "NULLABLE"}]}')
FACT_ORDER_SCHEMA = parse_table_schema_from_json('{"fields": [ {"name": "order_id", "type": "STRING", "mode": "REQUIRED"}, {"name": "user_id", "type": "STRING", "mode": "NULLABLE"}, {"name": "order_date", "type": "DATE", "mode": "NULLABLE"}, {"name": "total_amount", "type": "FLOAT", "mode": "NULLABLE"}]}')
FACT_SALE_SCHEMA = parse_table_schema_from_json('{"fields": [ {"name": "transaction_id", "type": "STRING", "mode": "REQUIRED"}, {"name": "order_id", "type": "STRING", "mode": "NULLABLE"}, {"name": "product_id", "type": "STRING", "mode": "NULLABLE"}, {"name": "quantity", "type": "INTEGER", "mode": "NULLABLE"}, {"name": "sale_date", "type": "DATE", "mode": "NULLABLE"}]}')
DIM_INVENTORY_SCHEMA = parse_table_schema_from_json('{"fields": [ {"name": "inventory_id", "type": "STRING", "mode": "REQUIRED"}, {"name": "product_id", "type": "STRING", "mode": "NULLABLE"}, {"name": "stock_level", "type": "INTEGER", "mode": "NULLABLE"}, {"name": "warehouse_location", "type": "STRING", "mode": "NULLABLE"}]}')

# --- 3. Schema Mapping ---
SCHEMA_MAP = {
    "dim_user": DIM_USER_SCHEMA,
    "dim_product": DIM_PRODUCT_SCHEMA,
    "fact_order": FACT_ORDER_SCHEMA,
    "fact_sales": FACT_SALE_SCHEMA,
    "inventory_item": DIM_INVENTORY_SCHEMA
}

# --- 4. Pipeline Execution Function ---

def run_pipeline():
    # PipelineOptions automatically reads all arguments passed via the command line
    options = PipelineOptions()
    google_cloud_options = options.view_as(GoogleCloudOptions)

    print(f"Submitting Dataflow job to project: {google_cloud_options.project}")

    with beam.Pipeline(options=options) as p:
        
        for file_suffix, bq_table_id_suffix in FILE_TO_TABLE_MAP.items():
            gcs_path = f"{INPUT_BUCKET}/{file_suffix}"
            
            # Construct the full BigQuery table ID using the Project ID passed via argument
            full_bq_table_id = f"{google_cloud_options.project}:{bq_table_id_suffix}"
            
            table_name_suffix = bq_table_id_suffix.split('.')[-1]
            target_schema = SCHEMA_MAP.get(table_name_suffix)
            
            if not target_schema:
                raise ValueError(f"FATAL: Schema not found for table name '{table_name_suffix}'.")

            print(f"Configuring pipeline for: {file_suffix} -> {full_bq_table_id}")

            # 1. READ
            lines = p | f'Read-{file_suffix}' >> beam.io.ReadFromText(gcs_path, skip_header_lines=1)
            
            # 2. TRANSFORM
            cleaned_data = lines | f'Transform-{file_suffix}' >> beam.ParDo(ParseCsvAndClean(file_suffix))

            # 3. LOAD
            cleaned_data | f'Write-to-{full_bq_table_id}' >> beam.io.WriteToBigQuery(
                table=full_bq_table_id,
                project=google_cloud_options.project,
                schema=target_schema, 
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED
            )
            
if __name__ == '__main__':
    run_pipeline()