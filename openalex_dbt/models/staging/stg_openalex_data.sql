select
    -- Core Identifiers
    cast(id as string) as id,
    cast(doi as string) as doi,

    -- Core Paper Information
    cast(title as string) as title,
    cast(display_name as string) as display_name,
    cast(publication_date as date) as publication_date,
    cast(publication_year as int64) as publication_year,
    cast(`language` as string) as language,
    cast(`type` as string) as article_type,  -- Renamed from 'type' to avoid SQL conflicts
    cast(abstract as string) as abstract,

    -- Authorship and Collaboration Details
    safe.parse_json(authorships) as authorships,
    cast(authors_count as int64) as authors_count,
    safe.parse_json(corresponding_author_ids) as corresponding_author_ids,
    safe.parse_json(corresponding_institution_ids) as corresponding_institution_ids,
    safe.parse_json(primary_topic) as primary_topic,
    safe.parse_json(topics) as all_topics,
    safe.parse_json(keywords) as keywords,
    safe.parse_json(concepts) as concepts,
    safe.parse_json(locations) as all_locations,
    safe.parse_json(primary_location) as primary_location,
    safe.parse_json(sustainable_development_goals) as sustainable_development_goals,
    safe.parse_json(awards) as awards,
    safe.parse_json(funders) as funders,
    safe.parse_json(institutions) as institutions,
    -- Preserving original column names and casts as requested for counts
    cast(countries_distinct_count as int64) as countries_distinct_count,
    cast(institutions_distinct_count as int64) as institutions_distinct_count,

    -- Bibliographic and Source Information
    safe.parse_json(biblio) as biblio,
    safe.parse_json(related_works) as related_works,
    safe.parse_json(`referenced_works`) as referenced_works,
    safe.parse_json(ids) as paper_sources,
    safe.parse_json(indexed_in) as indexed_sources,
    safe.parse_json(best_oa_location) as open_source_locations,

    -- Metrics and Citations
    cast(referenced_works_count as int64) as referenced_works_count,
    cast(cited_by_count as int64) as cited_by_count,
    cast(fwci as float64) as fwci,
    safe.parse_json(citation_normalized_percentile) as citation_normalized_percentile,
    safe.parse_json(cited_by_percentile_year) as cited_by_percentile_year,
    safe.parse_json(counts_by_year) as counts_by_year,

    -- Open Access and Content Flags
    safe.parse_json(open_access) as open_access,
    cast(is_paratext as boolean) as is_paratext,
    cast(is_retracted as boolean) as is_retracted,
    cast(is_xpac as boolean) as is_xpac,
    safe.parse_json(has_content) as has_content,
    cast(has_fulltext as boolean) as has_fulltext,

    -- Timestamps
    cast(created_date as timestamp) as created_date,
    cast(updated_date as timestamp) as updated_date,

    -- Less commonly queried JSON/structured data (kept at end)
    safe.parse_json(mesh) as mesh,
    safe.parse_json(apc_list) as apc_list,
    safe.parse_json(apc_paid) as apc_paid

from {{ source("openalex", "openalex_gcs") }}
