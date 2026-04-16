import click
import polars as pl
import pandas as pd
from sqlalchemy import create_engine
from google.cloud import bigquery

from constants import (
    FILE_PATH, CSV_SCHEMA, COLUMNS_NORMALIZED_DROP, MAIN_DF_REORDERED, PG_SCHEMAS
)
from utils import (
    preprocess_data, extract_side_tables, upload_table, 
    prepare_for_bigquery, upload_to_bigquery
)

# --- Main CLI ---

@click.command()
@click.option("--pg-host", default="localhost", help="PostgreSQL host.")
@click.option("--pg-port", default=5432, help="PostgreSQL port.")
@click.option("--pg-user", default="root", help="PostgreSQL user.")
@click.option("--pg-pass", default="root", help="PostgreSQL password.")
@click.option("--pg-db", default="openalex", help="PostgreSQL database name.")
@click.option("--reset-db", is_flag=True, help="Wipe existing tables and re-create them.")
@click.option("--num-rows", default=10000, help="Number of rows to process.")
@click.option("--sync-to-bigquery", is_flag=True, help="Sync data from Postgres to BigQuery.")
@click.option("--bq-project", default=None, help="Google Cloud Project ID for BigQuery.")
@click.option("--bq-dataset", default=None, help="BigQuery Dataset ID.")
def main(pg_host, pg_port, pg_user, pg_pass, pg_db, reset_db, num_rows, sync_to_bigquery, bq_project, bq_dataset):
    """OpenAlex Data Engineering Pipeline."""
    
    # Create DB Engine
    db_url = f"postgresql://{pg_user}:{pg_pass}@{pg_host}:{pg_port}/{pg_db}"
    engine = create_engine(db_url)

    print(f"Loading {num_rows} rows from {FILE_PATH}...")
    df = pl.read_csv(
        FILE_PATH,
        schema=CSV_SCHEMA,
        ignore_errors=True,
        infer_schema_length=0,
        n_rows=num_rows
    )

    print("Preprocessing data...")
    df_processed = preprocess_data(df)
    
    print("Extracting side tables...")
    authors_df, topics_df, citation_history_df = extract_side_tables(df_processed)

    # Final cleanup of main table
    df_final = df_processed.drop(COLUMNS_NORMALIZED_DROP).select(MAIN_DF_REORDERED)

    # Define Schemas with enforced types
    schemas = {
        "openalex_data": {
            "df": df_final,
            "sql_dtypes" : PG_SCHEMAS["openalex_data"]["sql_dtypes"]
        },
        "authors_data": {
            "df": authors_df,
            "sql_dtypes": PG_SCHEMAS["authors_data"]["sql_dtypes"]
        },
        "topics_data": {
            "df": topics_df,
            "sql_dtypes": PG_SCHEMAS["topics_data"]["sql_dtypes"]
        },
        "citation_history": {
            "df": citation_history_df,
            "sql_dtypes": PG_SCHEMAS["citation_history"]["sql_dtypes"]
        }
    }

    # Upload all tables
    for name, config in schemas.items():
        upload_table(engine, name, config["df"], reset_db)

    # --- BigQuery Sync ---
    if sync_to_bigquery:
        if not bq_project or not bq_dataset:
            print("Error: --bq-project and --bq-dataset are required when --sync-to-bigquery is used.")
            return

        print(f"--- Syncing data from Postgres to BigQuery ({bq_project}.{bq_dataset}) ---")
        bq_client = bigquery.Client(project=bq_project)

        pg_db_url = f"postgresql://{pg_user}:{pg_pass}@{pg_host}:{pg_port}/{pg_db}"
        pg_engine = create_engine(pg_db_url)

        for table_name in schemas.keys():
            print(f"Fetching data from PostgreSQL table: {table_name}")
            try:
                # Read from PostgreSQL into a Pandas DataFrame
                pg_df = pd.read_sql_table(table_name, pg_engine)
                
                # Ensure 'is_retracted' is a nullable boolean
                if 'is_retracted' in pg_df.columns and pg_df['is_retracted'].dtype == 'object':
                    pg_df['is_retracted'] = pg_df['is_retracted'].astype(pd.BooleanDtype())

                # Ensure 'mag' is a nullable integer
                if 'mag' in pg_df.columns and pg_df['mag'].dtype == 'float64':
                    pg_df['mag'] = pg_df['mag'].astype(pd.Int64Dtype())

                print(f"Preparing {table_name} for BigQuery...")
                prepared_df = prepare_for_bigquery(pg_df)

                bq_table_id = f"{bq_project}.{bq_dataset}.{table_name}"
                print(f"Uploading {table_name} to BigQuery table: {bq_table_id}")
                
                upload_to_bigquery(bq_client, prepared_df, bq_table_id, write_disposition="WRITE_TRUNCATE")

            except Exception as e:
                print(f"Failed to sync table {table_name} to BigQuery: {e}")
                
    print("Pipeline execution complete.")

if __name__ == "__main__":
    main()