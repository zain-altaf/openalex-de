with
    stg_data as (
        select
            id as work_id,
            doi as stg_doi,
            article_type,
            all_locations,
            open_source_locations,
            is_retracted
        from {{ ref("stg_openalex_data") }}
    ),

    base_doi as (
        select
            work_id,
            coalesce(
                stg_doi,
                concat(
                    'https://doi.org/',
                    json_value(json_query_array(all_locations)[safe_offset(0)], '$.id')
                ),
                json_value(open_source_locations, '$.doi')
            ) as doi
        from stg_data
    )

select
    s.work_id,
    b.doi,
    s.article_type,
    json_value(loc, '$.source.id') as source_id,
    json_value(loc, '$.source.display_name') as source_name,
    json_value(loc, '$.source.host_organization') as publisher_id,
    json_value(loc, '$.source.host_organization_name') as publisher_name,
    json_value(loc, '$.version') as version,
    safe_cast(json_value(loc, '$.is_oa') as boolean) as is_open_access,
    json_value(loc, '$.landing_page_url') as paper_url,
    json_value(loc, '$.pdf_url') as pdf_url,
    json_value(loc, '$.license') as license,
    s.is_retracted

from stg_data as s
join base_doi as b on s.work_id = b.work_id
cross join unnest(json_query_array(s.all_locations)) as loc
where s.all_locations is not null
  and s.is_retracted is false
