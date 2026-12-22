-- One row per user with normalised Private Identifiable Information (PII). The marts expose only the hash


with source as (

    select * from {{ source('raw', 'postgres_users') }}

),

latest as (

    -- the same user can appear in several daily partitions; keep the most recent version
    select * from source
    qualify row_number() over (
        partition by user_id
        order by updated_at desc, _load_date desc, _loaded_at desc
    ) = 1

),

cleaned as (

    select
        user_id,
        trim(full_name)                 as full_name,
        lower(trim(email))              as email,
        trim(phone_number)              as phone_number,
        initcap(trim(city))             as city,
        signup_at,
        lower(trim(account_status))     as account_status,
        updated_at,
        _loaded_at
    from latest

)

select
    *,
    split_part(email, '@', 2)           as email_domain,
    sha2(email, 256)                    as email_hash,
    account_status = 'active'           as is_active
from cleaned