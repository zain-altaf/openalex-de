/* 
This SQL intermediate will flatten the authorship information from the staging table, creating a row for each author-paper combination.
*/
with stg_data as (select id as work_id, authorships from {{ ref("stg_openalex_data") }})

select
    stg_data.work_id,
    -- 1. Author ID: Stripping URL prefix for clean foreign keys
    regexp_replace(
        json_value(auth_json, '$.author.id'), r'^https://openalex.org/A', ''
    ) as author_id,

    -- 2. Position
    json_value(auth_json, '$.author_position') as author_position,

    -- 3. Country Fallback: First institution country, then first entry in countries
    -- list
    coalesce(
        json_value(auth_json, '$.institutions[0].country_code'),
        json_value(auth_json, '$.countries[0]')
    ) as country,

    -- 4. Institution: Standardized name from the first institution listed
    json_value(auth_json, '$.institutions[0].display_name') as institution,

    -- 5. Author Name Fallback: Prioritize standardized display_name, fallback to raw
    -- string
    coalesce(
        json_value(auth_json, '$.author.display_name'),
        json_value(auth_json, '$.raw_author_name')
    ) as author_name

from
    stg_data,
    unnest(json_query_array(stg_data.authorships, '$')) as auth_json
    -- where stg_data.authorships is not null
