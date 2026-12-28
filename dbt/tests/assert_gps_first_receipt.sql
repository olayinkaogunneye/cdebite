with first_receipts as (
    select trim(ping_id) as ping_id, min(received_at) as first_received_at
    from {{ source('s3', 'driver_gps_pings') }}
    group by trim(ping_id)
)
select expected.ping_id
from first_receipts as expected
left join {{ ref('stg_driver_gps_pings') }} as staged
    on expected.ping_id = staged.ping_id
where staged.ping_id is null
   or staged.received_at is null
   or staged.received_at <> expected.first_received_at
