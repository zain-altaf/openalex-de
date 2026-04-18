import pandas as pd
import ast
import yaml
import os
import json
from dotenv import load_dotenv
from google.cloud import storage
from io import BytesIO
from constants import PANDAS_SCHEMA, POST_PROCESSING_SCHEMA, STR_LITERAL_COLS, DATE_COLS

load_dotenv() # Load environment variables from .env file

with open("pipeline/pipeline.yml", "r") as f:
    cfg = yaml.safe_load(f)

# load in the dataframe
df = pd.read_csv(
    cfg['files']['input_csv'],
    nrows=cfg['files']['sample_rows'],
    dtype=PANDAS_SCHEMA
)

def safe_literal_eval(val):
    if pd.isna(val) or val == "" or val == "[]" or val == "{}":
        return None
    try:
        return ast.literal_eval(val)
    except (ValueError, SyntaxError):
        return val  # Return as is if it's already an object or malformed

def reconstruct_abstract(inverted_index):
    """Reconstructs the original abstract text from the Inverted Index."""
    if not isinstance(inverted_index, dict):
        return None
    try:
        # Get all positions and find the max to determine length
        indices = [pos for positions in inverted_index.values() for pos in positions]
        if not indices:
            return ""
        
        max_index = max(indices)
        abstract_parts = [None] * (max_index + 1)
        
        for word, positions in inverted_index.items():
            for pos in positions:
                if pos <= max_index:
                    abstract_parts[pos] = word
        
        return " ".join([w for w in abstract_parts if w is not None])
    except (ValueError, TypeError, AttributeError):
        return None

def to_json_string(val):
    """Converts a Python object (dict/list) to a standard JSON string."""
    if val is None:
        return None
    if isinstance(val, (dict, list)):
        return json.dumps(val)
    return str(val)
    
# Mass apply literal_eval to string columns that represent lists/dicts
for col in STR_LITERAL_COLS:
    if col in df.columns:
        df[col] = df[col].apply(safe_literal_eval)

# Reconstruct abstract from the inverted index
if 'abstract_inverted_index' in df.columns:
    df['abstract'] = df['abstract_inverted_index'].apply(reconstruct_abstract)

# Round-trip: Convert Python objects back to standard JSON strings
# This ensures "Universal Portability" (double quotes, null, true/false)
# and prevents BigQuery schema-leak issues.
for col in STR_LITERAL_COLS:
    if col in df.columns:
        df[col] = df[col].apply(to_json_string)

# Mass apply date conversion
for col in DATE_COLS:
    if col in df.columns:
        df[col] = pd.to_datetime(df[col], errors='coerce').dt.tz_localize(None)

# Enforce post-processing schema
df = df.astype(POST_PROCESSING_SCHEMA)

def upload_to_gcs(df, bucket_name, destination_blob_name):
    """Uploads a pandas DataFrame to GCS as a Parquet file."""
    try:
        # Convert to parquet in memory
        parquet_buffer = BytesIO()
        df.to_parquet(parquet_buffer, index=False)
        
        # Upload to GCS
        # Note: requires GOOGLE_APPLICATION_CREDENTIALS to be set in environment
        storage_client = storage.Client()
        bucket = storage_client.bucket(bucket_name)
        blob = bucket.blob(destination_blob_name)
        
        blob.upload_from_string(parquet_buffer.getvalue(), content_type='application/octet-stream')
        print(f"File successfully uploaded to gs://{bucket_name}/{destination_blob_name}")
    except Exception as e:
        print(f"Error uploading to GCS: {e}")

if __name__ == "__main__":
    # If the user has configured GCS, attempt upload
    if cfg.get('gcs') and cfg['gcs'].get('bucket_name') != "your-bucket-name":
        upload_to_gcs(
            df, 
            cfg['gcs']['bucket_name'], 
            cfg['gcs']['destination_blob_name']
        )
    else:
        print("GCS not configured or using default placeholder. Skipping upload.")
        print(f"DataFrame info:\n{df.info()}")
