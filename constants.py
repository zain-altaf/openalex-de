import polars as pl
from sqlalchemy import Text, Date, Boolean, BigInteger, Integer, Float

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

# Define Schemas with enforced types for PostgreSQL
PG_SCHEMAS = {
    "openalex_data": {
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
        "sql_dtypes": {
            "work_id": Text, "author_name": Text, "author_id": Text,
            "position": Text, "country": Text, "institution": Text
        }
    },
    "topics_data": {
        "sql_dtypes": {
            "work_id": Text, "topic_id": Text, "topic_name": Text,
            "score": Float, "subfield": Text, "field": Text, "domain": Text
        }
    },
    "citation_history": {
        "sql_dtypes": {
            "work_id": Text, "year": Integer, "num_citations": Integer
        }
    }
}
