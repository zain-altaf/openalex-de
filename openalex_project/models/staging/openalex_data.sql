select * from {{ source("openalex_raw", "openalex_data") }}
