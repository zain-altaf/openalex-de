import numpy as np

# enforces pandas schema compliance
PANDAS_SCHEMA = {
    'id': "string",                   # Native nullable string
    'doi': "string",
    'title': "string",
    'display_name': "string",
    'ids': "string",
    'indexed_in': "string",
    'publication_date': "string",     # Still load as string to parse later
    'publication_year': 'Int64',      # Nullable integer
    'language': "string",
    'type': 'category',               # Categorical is still the best for this
    'authorships': "string",
    'authors_count': 'Int64',
    'corresponding_author_ids': "string",
    'corresponding_institution_ids': "string",
    'primary_topic': "string",
    'topics': "string",
    'keywords': "string",
    'concepts': "string",
    'locations': "string",
    'locations_count': 'Int64',
    'primary_location': "string",
    'best_oa_location': "string",
    'sustainable_development_goals': "string",
    'awards': "string",
    'funders': "string",
    'institutions': "string",
    'countries_distinct_count': 'Int64',
    'institutions_distinct_count': 'Int64',
    'open_access': "string",
    'is_paratext': "boolean",         # Nullable boolean
    'is_retracted': "boolean",
    'is_xpac': "boolean",
    'biblio': "string",
    'referenced_works': "string",
    'referenced_works_count': 'Int64',
    'related_works': "string",
    'abstract_inverted_index': "string",
    'cited_by_count': 'Int64',
    'counts_by_year': "string",
    'apc_list': "string",
    'apc_paid': "string",
    'fwci': np.float64,               # Float64 handles NaNs naturally
    'citation_normalized_percentile': "string",
    'cited_by_percentile_year': "string",
    'mesh': "string",
    'has_content': "string",
    'has_fulltext': 'boolean',
    'created_date': "string",
    'updated_date': "string"
}

# Schema after processing (literal eval and date conversion)
# Note: Complex columns are stored as JSON strings for maximum portability
POST_PROCESSING_SCHEMA = {
    'id': 'string',
    'doi': 'string',
    'title': 'string',
    'display_name': 'string',
    'ids': 'string',
    'indexed_in': 'string',
    'publication_date': 'datetime64[s]',
    'publication_year': 'Int64',
    'language': 'string',
    'type': 'category',
    'authorships': 'string',
    'authors_count': 'Int64',
    'corresponding_author_ids': 'string',
    'corresponding_institution_ids': 'string',
    'primary_topic': 'string',
    'topics': 'string',
    'keywords': 'string',
    'concepts': 'string',
    'locations': 'string',
    'locations_count': 'Int64',
    'primary_location': 'string',
    'best_oa_location': 'string',
    'sustainable_development_goals': 'string',
    'awards': 'string',
    'funders': 'string',
    'institutions': 'string',
    'countries_distinct_count': 'Int64',
    'institutions_distinct_count': 'Int64',
    'open_access': 'string',
    'is_paratext': 'boolean',
    'is_retracted': 'boolean',
    'is_xpac': 'boolean',
    'biblio': 'string',
    'referenced_works': 'string',
    'referenced_works_count': 'Int64',
    'related_works': 'string',
    'abstract_inverted_index': 'string',
    'abstract': 'string',  # Reconstructed from abstract_inverted_index
    'cited_by_count': 'Int64',
    'counts_by_year': 'string',
    'apc_list': 'string',
    'apc_paid': 'string',
    'fwci': 'float64',
    'citation_normalized_percentile': 'string',
    'cited_by_percentile_year': 'string',
    'mesh': 'string',
    'has_content': 'string',
    'has_fulltext': 'boolean',
    'created_date': 'datetime64[us]',
    'updated_date': 'datetime64[us]'
}

STR_LITERAL_COLS = [
    "ids", "indexed_in", "authorships", "corresponding_author_ids", 
    "corresponding_institution_ids", "primary_topic", "topics", 
    "keywords", "concepts", "locations", "primary_location", 
    "best_oa_location", "sustainable_development_goals", "awards", 
    "funders", "institutions", "open_access", "biblio", 
    "referenced_works", "related_works", "abstract_inverted_index", 
    "counts_by_year", "apc_list", "apc_paid", 
    "citation_normalized_percentile", "cited_by_percentile_year", 
    "mesh", "has_content"
]

DATE_COLS = ["publication_date", "created_date", "updated_date"]
