WITH staged AS (
    SELECT * FROM {{ ref('stg_restaurants') }}
),

cleaned AS (
    SELECT
        restaurant_id,
        TRIM(restaurant_name) AS restaurant_name,
        TRIM(address) AS address,
        INITCAP(
            TRIM(REGEXP_REPLACE(COALESCE(primary_type, 'restaurant'), '_restaurant$', ''))
        ) AS cuisine,
        website_uri,
        CASE WHEN rating BETWEEN 1.0 AND 5.0 THEN rating ELSE NULL END AS rating,
        COALESCE(user_ratings_total, 0) AS user_ratings_total,
        latitude,
        longitude,
        source_system,
        ingested_at
    FROM staged
    WHERE restaurant_name IS NOT NULL
      AND TRIM(restaurant_name) != ''
)

SELECT * FROM cleaned
