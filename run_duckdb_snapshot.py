import duckdb
import os

db_file = "openalex.duckdb"
conn_string = "host=localhost user=root password=root dbname=openalex port=5432"

try:
    # Connect to DuckDB, create the file if it doesn't exist
    con = duckdb.connect(database=db_file)

    # Install and load the Postgres extension
    con.execute("INSTALL postgres;")
    con.execute("LOAD postgres;")

    # Attach to the PostgreSQL database
    con.execute(f"ATTACH '{conn_string}' AS pg (TYPE POSTGRES);")

    # Create tables in DuckDB from PostgreSQL
    tables = ["openalex_data", "authors_data", "topics_data", "citation_history"]
    for table_name in tables:
        print(f"Copying table: {table_name}")
        con.execute(f"CREATE TABLE IF NOT EXISTS {table_name} AS SELECT * FROM pg.{table_name};")

    # Detach from PostgreSQL
    con.execute("DETACH pg;")
    print(f"Successfully snapshotted PostgreSQL tables to {db_file}")

except Exception as e:
    print(f"An error occurred: {e}")
finally:
    if 'con' in locals() and con:
        con.close()
