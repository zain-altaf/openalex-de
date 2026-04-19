with stg_data as (
    select 
        id as work_id,
        referenced_works 
    from {{ ref("stg_openalex_data") }}
)

select 
    stg_data.work_id,
    json_value(ref_item, '$') as referenced_work_id,
    offset_val + 1 as reference_position
from 
    stg_data, 
    unnest(json_query_array(stg_data.referenced_works, '$')) as ref_item with offset as offset_val
where stg_data.referenced_works is not null
