with source as (

    select * from {{ source('app_speech_raw', 'raw_learners') }}

),

renamed as (

    select
        trim(cast(learner_id as varchar)) as learner_id,
        lower(trim(cast(native_lang as varchar))) as native_language_code,
        lower(trim(cast(target_lang as varchar))) as target_language_code,
        lower(trim(cast(proficiency_tier as varchar))) as proficiency_tier,
        try_cast(trim(cast(signup_date as varchar)) as date) as signup_date

    from source

)

select * from renamed
