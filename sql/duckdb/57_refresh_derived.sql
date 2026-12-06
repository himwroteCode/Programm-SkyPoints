-- T_REFRESH_DERIVED (FR-21), per country table: Age and Stale_Member follow the calendar, not the data.
-- Only rows whose value flips as of CTL.AS_OF are rewritten (birthdays, members crossing the stale threshold).
UPDATE GOLD.{{ table }}
SET AGE = {{ AGE(DOB, a.AS_OF_DATE) }},
    STALE_MEMBER = {{ STALE(LAST_FLIGHT_DATE, a.AS_OF_DATE) }},
    UPDATED_AT = current_timestamp
FROM CTL.AS_OF a
WHERE AGE IS DISTINCT FROM {{ AGE(DOB, a.AS_OF_DATE) }}
   OR STALE_MEMBER IS DISTINCT FROM {{ STALE(LAST_FLIGHT_DATE, a.AS_OF_DATE) }};
