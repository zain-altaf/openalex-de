/* 
This SQL intermediate will flatten the authorship information from the staging table, creating a row for each author-paper combination and their associated institutions.
*/
with
    stg_data as (select id as work_id, authorships from {{ ref("stg_openalex_data") }}),

    flattened_authors as (
        select stg_data.work_id, auth_json
        from stg_data, unnest(json_query_array(stg_data.authorships, '$')) as auth_json
        where stg_data.authorships is not null
    )

select
    work_id,
    -- 1. Author ID: Kept as full URL
    json_value(auth_json, '$.author.id') as author_id,

    -- 3. Author Name Fallback: Prioritize standardized display_name
    coalesce(
        json_value(auth_json, '$.author.display_name'),
        json_value(auth_json, '$.raw_author_name')
    ) as author_name,

    -- 2. Position
    json_value(auth_json, '$.author_position') as author_position,

    -- 3. Is Corresponding
    safe_cast(
        json_value(auth_json, '$.is_corresponding') as boolean
    ) as is_corresponding,

    -- 5. Country: Specific to institution, fallback to author's first country entry
    coalesce(
        json_value(inst_json, '$.country_code'), json_value(auth_json, '$.countries[0]')
    ) as country,

    -- 4. ROR: Kept as full URL
    json_value(inst_json, '$.ror') as ror,

from flattened_authors
left join unnest(json_query_array(auth_json, '$.institutions')) as inst_json
