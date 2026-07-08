-- One row per region-disease-year with national share, the dashboard's spine.
with totals as (
    select report_year, disease, sum(case_count) as national_cases
    from {{ ref('stg_morbidity') }}
    group by 1, 2
)
select
    s.region,
    s.disease,
    s.report_year,
    sum(s.case_count)                                   as cases,
    sum(s.case_count) * 1.0 / nullif(t.national_cases, 0) as national_share
from {{ ref('stg_morbidity') }} s
join totals t using (report_year, disease)
group by 1, 2, 3, t.national_cases
