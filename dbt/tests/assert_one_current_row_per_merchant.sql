-- SCD2 invariant: every merchant has exactly one open (current) version. Returns offenders.
select merchant_id, count(*) as current_rows
from {{ source('gold', 'dim_merchant') }}
where is_current
group by merchant_id
having count(*) <> 1
