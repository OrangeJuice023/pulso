-- Standardize raw morbidity: trim, canonical region codes, non-negative counts only.
select
    lower(trim(disease))                      as disease,
    upper(trim(region))                       as region,
    cast(case_count as integer)               as case_count,
    report_year
from {{ source('raw', 'morbidity') }}
where case_count >= 0
