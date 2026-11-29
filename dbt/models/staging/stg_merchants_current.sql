-- Latest version of every merchant (the open row of the SCD2 dimension).
select
    merchant_id,
    merchant_name,
    cuisine_category_id,
    location_id,
    status  as current_status,
    rating  as current_rating
from {{ source('gold', 'dim_merchant') }}
where is_current
