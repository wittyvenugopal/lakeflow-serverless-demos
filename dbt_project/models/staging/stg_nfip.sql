select fipsCode as county_fips,
       cast(resPenetrationRate as double) as flood_insurance_take_up_rate
from {{ source('bronze', 'nfip_penetration') }}
