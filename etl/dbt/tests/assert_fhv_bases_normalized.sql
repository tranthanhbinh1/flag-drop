select dispatching_base_num
from {{ ref("fhv_bases") }}
where not regexp_full_match(dispatching_base_num, 'B[0-9]{5}')
