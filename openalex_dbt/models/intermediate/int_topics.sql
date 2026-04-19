with
    stg_data as (
        select 
            id as work_id, 
            all_topics, 
            primary_topic 
        from {{ ref("stg_openalex_data") }}
    ),

    flattened_topics as (
        select 
            work_id, 
            topic_json, 
            primary_topic
        from stg_data, unnest(json_query_array(stg_data.all_topics)) as topic_json
        where stg_data.all_topics is not null
    )

select
    work_id,
    json_value(topic_json, '$.id') as topic_id,
    json_value(topic_json, '$.display_name') as topic_name,
    safe_cast(json_value(topic_json, '$.score') as float64) as topic_score,
    
    case 
        when json_value(topic_json, '$.id') = json_value(primary_topic, '$.id') then true
        else false
    end as is_primary,

    json_value(topic_json, '$.domain.id') as domain_id,
    json_value(topic_json, '$.domain.display_name') as domain_name,
    json_value(topic_json, '$.field.id') as field_id,
    json_value(topic_json, '$.field.display_name') as field_name,
    json_value(topic_json, '$.subfield.id') as subfield_id,
    json_value(topic_json, '$.subfield.display_name') as subfield_name

from flattened_topics
