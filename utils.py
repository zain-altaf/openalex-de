import polars as pl
import ast
import json
import pandas as pd
from tqdm import tqdm
from sqlalchemy import create_engine, inspect
from google.cloud import bigquery
import numpy as np

from constants import (
    COLUMNS_TO_DROP, COLUMNS_NORMALIZED_DROP, MAIN_DF_REORDERED, IDS_DTYPE,
    CHUNK_SIZE, DB_INSERT_BATCH, PG_SCHEMAS
)

# --- Helper Functions ---

def safe_eval(val, default=None):
    """Safely evaluates a string literal as a Python object."""
    if not val or val in ["None", "[]", "{}"]:
        return default
    try:
        return ast.literal_eval(val)
    except (ValueError, SyntaxError, TypeError):
        return default

# --- Data Processing Functions ---

def extract_robust_authors(authorship_str):
    data = safe_eval(authorship_str, [])
    extracted = []
    for entry in data:
        # Get name from either display_name or raw_author_name
        author = entry.get('author', {})
        name = author.get('display_name') or entry.get('raw_author_name')
        
        # Format author_id
        raw_id = author.get('id', '')
        author_id = raw_id.replace('https://openalex.org/A', '') if raw_id else None
        
        # Institutions and Country
        inst_name, country = None, None
        institutions = entry.get('institutions', [])
        if institutions:
            inst_name = institutions[0].get('display_name')
            country = institutions[0].get('country_code')
        if not country and entry.get('countries'):
            country = entry.get('countries')[0]

        extracted.append({
            "author_name": name,
            "author_id": author_id,
            "position": entry.get('author_position'),
            "country": country,
            "institution": inst_name
        })
    return extracted

def extract_topic_hierarchy(topic_str):
    data = safe_eval(topic_str, [])
    return [{
        "topic_id": t.get('id', '').replace('https://openalex.org/', ''),
        "topic_name": t.get('display_name'),
        "score": t.get('score'),
        "subfield": t.get('subfield', {}).get('display_name'),
        "field": t.get('field', {}).get('display_name'),
        "domain": t.get('domain', {}).get('display_name')
    } for t in data]

def extract_yearly_counts(counts_str):
    data = safe_eval(counts_str, [])
    return [{"year": int(d['year']), "num_citations": int(d['cited_by_count'])} for d in data]

def extract_biblio_robust(biblio_str):
    b = safe_eval(biblio_str, {})
    return {
        "volume": b.get("volume"),
        "issue": b.get("issue"),
        "first_page": b.get("first_page"),
        "last_page": b.get("last_page")
    }

def clean_id_list(id_list_str):
    urls = safe_eval(id_list_str, [])
    return [url.replace('https://openalex.org/', '') for url in urls]

def reconstruct_abstract(inverted_index_str):
    """Reconstructs the original abstract text from the Inverted Index."""
    inverted_index = safe_eval(inverted_index_str)
    if not inverted_index:
        return None
    try:
        max_index = max(max(pos) for pos in inverted_index.values())
        abstract_parts = [None] * (max_index + 1)
        for word, positions in inverted_index.items():
            for pos in positions:
                abstract_parts[pos] = word
        return " ".join([w for w in abstract_parts if w is not None])
    except (ValueError, TypeError):
        return None

def extract_percentile_value(percentile_str):
    data = safe_eval(percentile_str, {})
    return data.get('value')

def extract_percentile_bounds(percentile_str):
    p = safe_eval(percentile_str, {})
    return {
        "min_cited_by_percentile_year": float(p.get('min')) if p.get('min') is not None else None,
        "max_cited_by_percentile_year": float(p.get('max')) if p.get('max') is not None else None
    }

# --- Core Logic ---

def preprocess_data(df: pl.DataFrame) -> pl.DataFrame:
    """Orchestrates all preprocessing steps."""
    # 1. Initial cleanup & Basic Transformations
    df = df.drop(COLUMNS_TO_DROP)
    df = df.with_columns([
        pl.col("id").str.strip_prefix("https://openalex.org/").cast(pl.String),
        pl.col("publication_date").str.to_date(strict=False).cast(pl.Date)
    ])

    # 2. Complex Extractions (Structs/Lists)
    df = df.with_columns([
        pl.col("ids").map_elements(lambda x: safe_eval(x, {}), return_dtype=IDS_DTYPE).alias("ids_struct"),
        pl.col("biblio").map_elements(extract_biblio_robust, return_dtype=pl.Struct({
            "volume": pl.String, "issue": pl.String, "first_page": pl.String, "last_page": pl.String
        })).alias("bib_data"),
        pl.col("referenced_works").map_elements(clean_id_list, return_dtype=pl.List(pl.String)),
        pl.col("related_works").map_elements(clean_id_list, return_dtype=pl.List(pl.String)),
        pl.col("abstract_inverted_index").map_elements(reconstruct_abstract, return_dtype=pl.String).alias("abstract"),
        pl.col("citation_normalized_percentile").map_elements(extract_percentile_value, return_dtype=pl.Float64),
        pl.col("cited_by_percentile_year").map_elements(
            extract_percentile_bounds,
            return_dtype=pl.Struct({
                "min_cited_by_percentile_year": pl.Float64, 
                "max_cited_by_percentile_year": pl.Float64
            })
        ).alias("percentile_bounds")
    ])

    # 3. Flatten Structs
    df = df.with_columns([
        pl.col("ids_struct").struct.field("mag").cast(pl.Int64).alias("mag"),
        pl.col("ids_struct").struct.field("pmid").cast(pl.String).alias("pmid"),
    ]).unnest("bib_data", "percentile_bounds")

    return df

def extract_side_tables(df: pl.DataFrame):
    """Extracts authors, topics, and citation history into separate DataFrames."""
    
    authors_df = (
        df.select([
            pl.col("id").alias("work_id"),
            pl.col("authorships").map_elements(extract_robust_authors, return_dtype=pl.List(pl.Struct({
                "author_name": pl.String, "author_id": pl.String, "position": pl.String,
                "country": pl.String, "institution": pl.String
            }))).alias("author_data")
        ])
        .explode("author_data").unnest("author_data")
    )

    topics_df = (
        df.select([
            pl.col("id").alias("work_id"),
            pl.col("topics").map_elements(extract_topic_hierarchy, return_dtype=pl.List(pl.Struct({
                "topic_id": pl.String, "topic_name": pl.String, "score": pl.Float64,
                "subfield": pl.String, "field": pl.String, "domain": pl.String
            }))).alias("topic_data")
        ])
        .explode("topic_data").unnest("topic_data")
    )

    citation_history_df = (
        df.select([
            pl.col("id").alias("work_id"),
            pl.col("counts_by_year").map_elements(extract_yearly_counts, return_dtype=pl.List(pl.Struct({
                "year": pl.Int64, "num_citations": pl.Int64
            }))).alias("yearly_data")
        ])
        .explode("yearly_data").unnest("yearly_data").drop_nulls()
    )

    return authors_df, topics_df, citation_history_df

def upload_table(engine, table_name, pl_df, reset_db):
    """
    Ingests Polars DataFrame to Postgres. 
    Guarantees all rows are saved by separating table creation from data insertion.
    """
    print(f"--- Processing Table: {table_name} ---")
    
    total_rows = len(pl_df)
    if total_rows == 0:
        print(f"Skipping {table_name}: No data found.")
        return

    # Get SQL dtypes from constants
    sql_dtypes = PG_SCHEMAS[table_name]["sql_dtypes"]

    # 1. PRE-PROCESSING (Polars level)
    # Convert Lists to comma-separated strings (OpenAlex common requirement)
    list_cols = [col for col, dtype in pl_df.schema.items() if isinstance(dtype, pl.List)]
    if list_cols:
        pl_df = pl_df.with_columns([pl.col(list_cols).list.join(", ")])

    # Clean string artifacts (e.g., '1.0' -> '1')
    str_cols = [col for col, dtype in pl_df.schema.items() if dtype == pl.String]
    if str_cols:
        pl_df = pl_df.with_columns([
            pl.col(str_cols).str.replace(r"\.0$", "")
        ])

    # 2. SCHEMA INITIALIZATION (Outside the loop)
    # We check if we need to drop/recreate the table structure once.
    inspector = inspect(engine)
    exists = inspector.has_table(table_name)

    if reset_db or not exists:
        print(f"Creating/Resetting schema for '{table_name}'...")
        # We take a 0-row slice just to define the table structure in SQL
        # 'replace' here is safe because it only runs ONCE before the loop
        pl_df.limit(0).to_pandas().to_sql(
            name=table_name, 
            con=engine, 
            if_exists="replace", 
            index=False, 
            dtype=sql_dtypes
        )
    
    try:
        with tqdm(total=total_rows, desc=f"Pushing {table_name}") as pbar:
            # .iter_slices() is a generator; it doesn't load the whole DF into memory
            for chunk_pl in pl_df.iter_slices(n_rows=CHUNK_SIZE):
                # Convert this slice to pandas for .to_sql
                chunk_pd = chunk_pl.to_pandas(use_pyarrow_extension_array=True)
                
                chunk_pd.to_sql(
                    name=table_name,
                    con=engine,
                    if_exists="append", # HARDCODED to append
                    index=False,
                    method="multi",     # Faster bulk insert
                    chunksize=DB_INSERT_BATCH      # DB-side batch size
                )
                pbar.update(len(chunk_pd))

        print(f"Successfully uploaded {total_rows} rows to {table_name}.")

    except Exception as e:
        print(f"Critical error during {table_name} upload: {e}")

def prepare_for_bigquery(df: pd.DataFrame) -> pd.DataFrame:
    """Standardizes types for BigQuery compatibility."""
    for col in df.columns:
        # 1. Serialize Complex Types (JSON/Lists)
        if df[col].apply(lambda x: isinstance(x, (dict, list))).any():
            df[col] = df[col].apply(lambda x: json.dumps(x) if pd.notnull(x) else None)

        # 2. Standardize Object Dtypes
        if df[col].dtype == "object":
            df[col] = df[col].astype("string")
    return df

def upload_to_bigquery(bq_client: bigquery.Client, df: pd.DataFrame, table_id: str, write_disposition: str = "WRITE_TRUNCATE"):
    """
    Uploads a Pandas DataFrame to BigQuery.
    """
    job_config = bigquery.LoadJobConfig(write_disposition=write_disposition)
    try:
        job = bq_client.load_table_from_dataframe(df, table_id, job_config=job_config)
        job.result() # Wait for the job to complete
        print(f"Successfully uploaded {len(df)} rows to BigQuery table: {table_id}")
    except Exception as e:
        print(f"Error uploading to BigQuery table {table_id}: {e}")
        raise