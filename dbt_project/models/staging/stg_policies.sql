select policy_id, customer_id, quote_id, effective_date, policy_status,
       annual_premium, county_fips
from {{ source('silver', 'policy_current') }}
