WITH raw_source AS (
    SELECT
        raw_payload,
        ingested_at,
        source_file
    FROM {{ source('bronze', 'bronze_restaurants') }}
    WHERE COALESCE(
        raw_payload:id::STRING,
        raw_payload:place_id::STRING,
        raw_payload:fsq_id::STRING
    ) IS NOT NULL
),

parsed_restaurants AS (
    SELECT
        COALESCE(
            raw_payload:id::STRING,
            raw_payload:place_id::STRING,
            raw_payload:fsq_id::STRING
        ) AS restaurant_id,
        COALESCE(
            raw_payload:displayName:text::STRING,
            raw_payload:restaurant_name::STRING,
            raw_payload:name::STRING
        ) AS restaurant_name,
        COALESCE(
            raw_payload:formattedAddress::STRING,
            raw_payload:formatted_address::STRING,
            raw_payload:address::STRING
        ) AS address,
        COALESCE(
            raw_payload:primaryType::STRING,
            raw_payload:cuisine::STRING,
            'restaurant'
        ) AS primary_type,
        raw_payload:websiteUri::STRING AS website_uri,
        TRY_CAST(raw_payload:rating::STRING AS DOUBLE) AS rating,
        TRY_CAST(raw_payload:userRatingCount::STRING AS INT) AS user_ratings_total,
        TRY_CAST(
            COALESCE(
                raw_payload:location:latitude::STRING,
                raw_payload:latitude::STRING
            ) AS DOUBLE
        ) AS latitude,
        TRY_CAST(
            COALESCE(
                raw_payload:location:longitude::STRING,
                raw_payload:longitude::STRING
            ) AS DOUBLE
        ) AS longitude,
        COALESCE(raw_payload:source::STRING, 'unknown') AS source_system,
        ingested_at
    FROM raw_source
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY COALESCE(
            raw_payload:id::STRING,
            raw_payload:place_id::STRING,
            raw_payload:fsq_id::STRING
        )
        ORDER BY
            CASE WHEN raw_payload:websiteUri::STRING IS NOT NULL THEN 0 ELSE 1 END,
            ingested_at DESC
    ) = 1
)

SELECT * FROM parsed_restaurants