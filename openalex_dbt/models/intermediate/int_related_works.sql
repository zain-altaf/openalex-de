with stg_data as (
    select 
        id as work_id,
        related_works 
    from {{ ref("stg_openalex_data") }}
)

select 
    stg_data.work_id,
    json_value(related_item, '$') as related_work_id,
    offset_val + 1 as related_works_position
from 
    stg_data, 
    unnest(json_query_array(stg_data.related_works, '$')) as related_item with offset as offset_val
where stg_data.related_works is not null
