import polars as pl
import ast
import click
import pandas as pd
from tqdm import tqdm
from sqlalchemy import create_engine, Text, Date, Boolean, BigInteger, Integer, Float, inspect
from google.cloud import bigquery
import json

# --- Constants & Configuration ---
FILE_PATH = "2026-03-30-part-0000-short.csv"
CHUNK_SIZE = 10000  
DB_INSERT_BATCH = 1000

CSV_SCHEMA = {
    'id': pl.String,
    'doi': pl.String,
    'title': pl.String,
    'display_name': pl.String,
    'ids': pl.String,
    'indexed_in': pl.String,
    'publication_date': pl.String,
    'publication_year': pl.Int64,
    'language': pl.String,
    'type': pl.Categorical,
    'authorships': pl.String,
    'authors_count': pl.Int64,
    'corresponding_author_ids': pl.String,
    'corresponding_institution_ids': pl.String,
    'primary_topic': pl.String,
    'topics': pl.String,
    'keywords': pl.String,
    'concepts': pl.String,
    'locations': pl.String,
    'locations_count': pl.Int64,
    'primary_location': pl.String,
    'best_oa_location': pl.String,
    'sustainable_development_goals': pl.String,
    'awards': pl.String,
    'funders': pl.String,
    'institutions': pl.String,
    'countries_distinct_count': pl.Int64,
    'institutions_distinct_count': pl.Int64,
    'open_access': pl.String,
    'is_paratext': pl.Boolean,
    'is_retracted': pl.Boolean,
    'is_xpac': pl.Boolean,
    'biblio': pl.String,
    'referenced_works': pl.String,
    'referenced_works_count': pl.Int64,
    'related_works': pl.String,
    'abstract_inverted_index': pl.String,
    'cited_by_count': pl.Int64,
    'counts_by_year': pl.String,
    'apc_list': pl.String,
    'apc_paid': pl.String,
    'fwci': pl.Float64,
    'citation_normalized_percentile': pl.String,
    'cited_by_percentile_year': pl.String,
    'mesh': pl.String,
    'has_content': pl.String,
    'has_fulltext': pl.Boolean,
    'created_date': pl.String,
    'updated_date': pl.String
}

COLUMNS_TO_DROP = [
    "indexed_in", "display_name", "publication_year", "language", 
    "authors_count", "corresponding_author_ids", "corresponding_institution_ids",
    "keywords", "concepts", "locations_count", "best_oa_location", "sustainable_development_goals",
    "awards", "funders", "institutions", "countries_distinct_count", "institutions_distinct_count",
    "open_access", "is_paratext", "is_xpac", "apc_list", "apc_paid", "mesh", "has_content",
    "has_fulltext", "created_date", "updated_date", "locations", "primary_location", "primary_topic"
]

COLUMNS_NORMALIZED_DROP = [
    'ids', 'ids_struct', 'authorships', 'topics',
    'abstract_inverted_index', 'biblio', 'counts_by_year',
    'citation_normalized_percentile', 'cited_by_percentile_year'
]

MAIN_DF_REORDERED = [
    "id", "doi", "title", "abstract",
    "publication_date", "type", "is_retracted",
    "cited_by_count", "fwci", 
    "min_cited_by_percentile_year", "max_cited_by_percentile_year",
    "volume", "issue", "first_page", "last_page",
    "referenced_works_count", "referenced_works", "related_works",
    "pmid", "mag"
]

# ID struct for extraction
IDS_DTYPE = pl.Struct([
    pl.Field("openalex", pl.Utf8),
    pl.Field("doi", pl.Utf8),
    pl.Field("pmid", pl.Utf8),
    pl.Field("mag", pl.Utf8),
])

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

# --- Core Logic ---

def preprocess_data(df):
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

def extract_side_tables(df):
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

def upload_table(engine, table_name, pl_df, sql_dtypes, reset_db):
    """
    Ingests Polars DataFrame to Postgres. 
    Guarantees all rows are saved by separating table creation from data insertion.
    """
    print(f"\n--- Processing Table: {table_name} ---")
    
    total_rows = len(pl_df)
    if total_rows == 0:
        print(f"Skipping {table_name}: No data found.")
        return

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
            "sql_dtypes" : {
                'id': Text, 'doi': Text, 'title': Text, 'abstract': Text,
                'publication_date': Date, 'type': Text, 'is_retracted': Boolean,
                'cited_by_count': Integer, 'fwci': Float, 'min_cited_by_percentile_year': Float,
                'max_cited_by_percentile_year': Float, 'volume': Text, 'issue': Text,
                'first_page': Text, 'last_page': Text, 'referenced_works_count': Integer,
                'referenced_works': Text, 'related_works': Text, 'pmid': Text, 'mag': BigInteger
            }
        },
        "authors_data": {
            "df": authors_df,
            "sql_dtypes": {
                "work_id": Text, "author_name": Text, "author_id": Text,
                "position": Text, "country": Text, "institution": Text
            }
        },
        "topics_data": {
            "df": topics_df,
            "sql_dtypes": {
                "work_id": Text, "topic_id": Text, "topic_name": Text,
                "score": Float, "subfield": Text, "field": Text, "domain": Text
            }
        },
        "citation_history": {
            "df": citation_history_df,
            "sql_dtypes": {
                "work_id": Text, "year": Integer, "num_citations": Integer
            }
        }
    }

    # Upload all tables
    for name, config in schemas.items():
        upload_table(engine, name, config["df"], config["sql_dtypes"], reset_db)

    # --- BigQuery Sync ---
    if sync_to_bigquery:
        if not bq_project or not bq_dataset:
            print("Error: --bq-project and --bq-dataset are required when --sync-to-bigquery is used.")
            return

        print(f"\n--- Syncing data from Postgres to BigQuery ({bq_project}.{bq_dataset}) ---")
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

                print(f"Preparing {table_name} for BigQuery...")
                prepared_df = prepare_for_bigquery(pg_df)

                bq_table_id = f"{bq_project}.{bq_dataset}.{table_name}"
                print(f"Uploading {table_name} to BigQuery table: {bq_table_id}")
                
                upload_to_bigquery(bq_client, prepared_df, bq_table_id, write_disposition="WRITE_TRUNCATE")

            except Exception as e:
                print(f"Failed to sync table {table_name} to BigQuery: {e}")
                
    print("\nPipeline execution complete.")

if __name__ == "__main__":
    main()
