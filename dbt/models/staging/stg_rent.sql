-- Every Zillow file holds the full history, so only the newest file is used
select
    zip_code,
    cast(month as date) as month,
    rent_index
from {{ source('raw', 'zillow_zori') }}
where snapshot_month = (select max(snapshot_month) from {{ source('raw', 'zillow_zori') }})
