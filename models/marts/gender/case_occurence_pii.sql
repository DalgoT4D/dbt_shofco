{{ config(
  materialized='table',
  tags= ["commcare_extraction", "gender_cases", "gender"]
) }}

with
safe_house_data as (
    select
        case_id,
        parent_case_id,
        {{ validate_date("date_of_safehouse_onboarding") }} as date_of_safe_house_onboarding,
        {{ validate_date("date_of_discharge") }} as date_of_safe_house_discharge
    from {{ ref("staging_gender_safe_house_commcare") }}
    where {{ validate_date("date_of_safehouse_onboarding") }} is not NULL
),

case_occurrences_data as (
    select
        case_id,        CASE 
            WHEN LOWER(assigned_to) = 'wilson.onyango'     THEN 'wilson.obiero'
            WHEN LOWER(assigned_to) = 'zena.khassim'       THEN 'zena.kassim'
            WHEN LOWER(assigned_to) = 'damaris.walengwa'   THEN 'damaris.walegwa'
            WHEN LOWER(assigned_to) = 'elphas.mtekwa'      THEN 'elphus.mtekwa'
            WHEN LOWER(assigned_to) = 'triza.njeri'        THEN 'trizah.njeri'
            WHEN LOWER(assigned_to) = 'wmwita'             THEN 'w.mwita'
            WHEN LOWER(assigned_to) = 'eanas.makokha'      THEN 'esnas.makokha'
            WHEN LOWER(assigned_to) = 'amina.katata'       THEN 'amina.katana'
            WHEN LOWER(assigned_to) = 'emmaculate.achieng' THEN 'emma.achieng'
            ELSE assigned_to
        END as assigned_to,
        previous_case_number,
        case_summary_notes,
        date_modified::timestamptz as date_modified,
        {{ validate_date("date_of_reporting") }} as date_of_case_reporting,
        cast(
            to_char({{ validate_date("date_of_reporting") }}, 'YYYYMMDD') as integer
        ) as case_reporting_datekey,

        case
            when case_intake_date is NULL
                then {{ validate_date("date_of_reporting") }}
            else {{ validate_date("case_intake_date") }}
        end as date_of_case_intake,

        case
            when case_intake_date is NULL
                then cast(to_char({{ validate_date("date_of_reporting") }}, 'YYYYMMDD') as integer)
            else cast(to_char({{ validate_date("date_of_reporting") }}, 'YYYYMMDD') as integer)
        end as case_intake_datekey,
        {{ validate_date("date_of_case_closure") }} as date_of_case_closure,
        {{ validate_date("case_assignment_date") }} as date_of_case_assignment,
        case 
            when {{ validate_date("case_intake_date") }} is not NULL
                then 
                    case 
                        when {{ validate_date("date_of_case_closure") }} is not NULL
                            then 
                                ({{ validate_date("date_of_case_closure") }} - {{ validate_date("case_intake_date") }})
                        else 
                            (current_date - {{ validate_date("case_intake_date") }})
                    end
        end as case_duration_in_days,
        gender_site_code_of_reporting,
        where_was_the_client_referred_to as case_referred_to_location,
        case_number,
        case_name,
        assault_type,
        sexual_assault_type,
        other_assault_type,
        {{ gender_case_category("assault_type", "sexual_assault_type", "other_assault_type") }} as cleaned_assault_type,
        {{ gender_case_sub_type("assault_type", "sexual_assault_type", "other_assault_type") }} as cleaned_assault_sub_type,

        -- Split assault types into multiple rows
        -- unnest(string_to_array(assault_type, ' ')) as assault_type,

        case
            when where_was_the_client_referred_to like '%safe_house%' then 'yes'
            else 'no'
        end as referred_to_safe_house,
        case
            when where_was_the_client_referred_to like '%other_shofco_programs%' then 'yes'
            else 'no'
        end as referred_to_other_shofco_programs,
        case
            when where_was_the_client_referred_to like '%district_children_officers%' then 'yes'
            else 'no'
        end as referred_to_dco,
        case
            when where_was_the_client_referred_to like '%psychosocial_support_and_counseling%' then 'yes'
            else 'no'
        end as referred_to_counseling_and_support,
        case
            when where_was_the_client_referred_to like '%police%' then 'yes'
            else 'no'
        end as referred_to_police,
        case
            when where_was_the_client_referred_to like '%medical%' then 'yes'
            else 'no'
        end as referred_for_medical_intervention,
        village_of_incident_report as incident_report_village_name,
        LOWER(
            REPLACE(
                REPLACE(
                    REPLACE(
                        REPLACE(ward_of_incident_report, '/', '_'),
                    ' ', '_'),
                '-', '_'),
            '''', '')
        ) as incident_report_ward_code,
        LOWER(
            REPLACE(
                REPLACE(constituency_of_incident_report, '__', '_'),
            '-', '_')
        ) as incident_report_constituency_code,
        LOWER(county_of_incident_report) as incident_report_county_code,
        case
            when (date_of_case_closure is NULL) then 'no' else 'yes'
        end as case_is_closed,
        -- SHOFCO's own closure flag, set by the Case Closure form (1 = closed).
        -- CommCare's built-in "closed" flag is NOT used for this, so it often stays false.
        case
            when trim(case_closure_status) = '1' then 'yes'
            else 'no'
        end as case_closure_status,
        is_the_case_proceeding_to_court,
        case
            when
                (
                    is_the_case_proceeding_to_court = 'yes'
                    and date_of_case_closure is NULL
                )
                then 'yes'
            else 'no'
        end as case_still_in_court,
        {{ validate_date("date_of_court_followup") }} as date_of_court_followup,
        at_what_stage_is_the_court_case_currently_at as stage_of_case_in_court,
        case_reported_to_police,
        reported_by,
        medium_of_reporting,
        parent_case_id,
        parent_case_type,
        closed,
        survivor_gender,
        what_is_the_age_provided,
        was_the_perpetrator_convicted,
        conviction_comments
    from {{ ref("staging_gender_case_occurrences_commcare") }}
),

deduplicated_cases as (
    select distinct on (case_id) *
    from case_occurrences_data
    order by case_id, date_of_case_reporting desc nulls last
)

select distinct
    cases.case_id,
    cases.assigned_to,
    cases.previous_case_number,
    cases.case_summary_notes,
    cases.date_modified,
    cases.date_of_case_reporting,
    cases.case_reporting_datekey,
    cases.date_of_case_intake,
    cases.case_intake_datekey,
    cases.date_of_case_closure,
    cases.date_of_case_assignment,
    cases.case_duration_in_days,
    cases.gender_site_code_of_reporting,
    cases.case_referred_to_location,
    cases.case_number,
    cases.case_name,
    cases.assault_type,
    cases.sexual_assault_type,
    cases.other_assault_type,
    cases.cleaned_assault_type,
    cases.cleaned_assault_sub_type,
    cases.referred_to_safe_house,
    cases.referred_to_other_shofco_programs,
    cases.referred_to_dco,
    cases.referred_to_counseling_and_support,
    cases.referred_to_police,
    cases.referred_for_medical_intervention,
    cases.incident_report_village_name,
    cases.incident_report_ward_code,
    cases.incident_report_constituency_code,
    cases.incident_report_county_code,
    cases.case_is_closed,
    cases.case_closure_status,
    cases.is_the_case_proceeding_to_court,
    cases.case_still_in_court,
    cases.date_of_court_followup,
    cases.stage_of_case_in_court,
    cases.case_reported_to_police,
    cases.reported_by,
    cases.medium_of_reporting,
    cases.parent_case_id,
    cases.parent_case_type,
    cases.closed,
    cases.was_the_perpetrator_convicted,
    cases.conviction_comments,
    safe_house_data.date_of_safe_house_onboarding,
    safe_house_data.date_of_safe_house_discharge,
    current_date - cases.date_of_case_intake as days_since_intake,
    coalesce(survivors.gender, cases.survivor_gender) as survivor_gender,
    coalesce(survivors.age, 
        case 
            when nullif(cases.what_is_the_age_provided, '') ~ '^[0-9]+\.?[0-9]*$' 
            then round(nullif(cases.what_is_the_age_provided, '')::numeric)::int
            else null 
        end) as survivor_age,
    case
        when coalesce(survivors.age, 
            case 
                when nullif(cases.what_is_the_age_provided, '') ~ '^[0-9]+\.?[0-9]*$' 
                then round(nullif(cases.what_is_the_age_provided, '')::numeric)::int
                else null 
            end) < 13 then '<13 years'
        when coalesce(survivors.age, 
            case 
                when nullif(cases.what_is_the_age_provided, '') ~ '^[0-9]+\.?[0-9]*$' 
                then round(nullif(cases.what_is_the_age_provided, '')::numeric)::int
                else null 
            end) between 13 and 17 then '13 - 17 years'
        when coalesce(survivors.age, 
            case 
                when nullif(cases.what_is_the_age_provided, '') ~ '^[0-9]+\.?[0-9]*$' 
                then round(nullif(cases.what_is_the_age_provided, '')::numeric)::int
                else null 
            end) between 18 and 35 then '18 - 35 years'
        when coalesce(survivors.age, 
            case 
                when nullif(cases.what_is_the_age_provided, '') ~ '^[0-9]+\.?[0-9]*$' 
                then round(nullif(cases.what_is_the_age_provided, '')::numeric)::int
                else null 
            end) between 36 and 50 then '36 - 50 years'
        when coalesce(survivors.age, 
            case 
                when nullif(cases.what_is_the_age_provided, '') ~ '^[0-9]+\.?[0-9]*$' 
                then round(nullif(cases.what_is_the_age_provided, '')::numeric)::int
                else null 
            end) > 50 then 'Above 50 years'
        else 'Unknown'
    end as age_group,
    INITCAP(REPLACE(
        COALESCE(locations.county_name, cases.incident_report_county_code),
    '_', ' ')) as county,
    INITCAP(REPLACE(
        COALESCE(locations.constituency_name, cases.incident_report_constituency_code),
    '_', ' ')) as case_constituency_name,
    INITCAP(REPLACE(
        COALESCE(locations.ward_name, cases.incident_report_ward_code),
    '_', ' ')) as case_ward_name,
    INITCAP(gender_sites.site_name) as site,
    case when cases.case_referred_to_location is NULL then 'Yes' else 'No' end as is_case_referred

from deduplicated_cases as cases
left join
    safe_house_data
    on cases.case_id = safe_house_data.parent_case_id
left join
    {{ ref("survivors_data") }} as survivors
    on cases.parent_case_id = survivors.case_id
left join
    {{ source("staging_gender", "dim_location_administrative_units") }} as locations
    on
        LOWER(cases.incident_report_county_code) = LOWER(locations.county_code)
        and LOWER(
                REPLACE(REPLACE(cases.incident_report_constituency_code, '__', '_'), '-', '_')
            ) = LOWER(locations.constituency_id)
        and LOWER(
                REPLACE(REPLACE(REPLACE(REPLACE(
                    cases.incident_report_ward_code, '/', '_'), ' ', '_'), '-', '_'), '''', '')
            ) = LOWER(REPLACE(locations.ward_id, '''', ''))
left join
    {{ source("staging_gender", "dim_gender_sites") }} as gender_sites
    on cases.gender_site_code_of_reporting = gender_sites.site_code