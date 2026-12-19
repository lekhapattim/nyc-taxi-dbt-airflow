-- Coverage gate: staged trips must account for at least 90% of the
-- raw source rows recorded at load time. Staging drops null-timestamp
-- rows and duplicates, so some loss is expected — silent large loss
-- is not. TODO(you): tune the threshold once you see real numbers,
-- and decide whether quarantined rows should count toward coverage.
with staged as (
    select source_month, count(*) as staged_rows
    from {{ ref('stg_trips') }}
    group by source_month
),

logged as (
    select source_month, source_rows
    from {{ source('raw', 'load_log') }}
)

select
    l.source_month,
    l.source_rows,
    coalesce(s.staged_rows, 0) as staged_rows
from logged l
left join staged s using (source_month)
where coalesce(s.staged_rows, 0) < 0.90 * l.source_rows
