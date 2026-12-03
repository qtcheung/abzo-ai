WITH raw_source AS (
    SELECT
        raw_payload,
        ingested_at,
        source_file
    FROM {{ source('bronze', 'bronze_menu_items') }}
    WHERE raw_payload:dish_name::STRING IS NOT NULL
      AND TRIM(raw_payload:dish_name::STRING) != ''
),

parsed_menu_items AS (
    SELECT
        COALESCE(
            raw_payload:menu_item_id::STRING,
            MD5(CONCAT_WS('|',
                COALESCE(raw_payload:restaurant_id::STRING, raw_payload:place_id::STRING),
                LOWER(TRIM(raw_payload:dish_name::STRING))
            ))
        ) AS menu_item_id,
        COALESCE(
            raw_payload:restaurant_id::STRING,
            raw_payload:place_id::STRING
        ) AS restaurant_id,
        COALESCE(
            raw_payload:restaurant_name::STRING,
            raw_payload:name::STRING
        ) AS restaurant_name,
        TRIM(raw_payload:dish_name::STRING) AS dish_name,
        TRIM(
            REGEXP_REPLACE(
                REGEXP_REPLACE(LOWER(TRIM(raw_payload:dish_name::STRING)), '^new\\s+|[®™]', ''),
                '\\s+',
                ' '
            )
        ) AS cleaned_dish_name,
        COALESCE(NULLIF(TRIM(raw_payload:category::STRING), ''), 'Uncategorized') AS category,
        TRY_CAST(REGEXP_REPLACE(raw_payload:price::STRING, '[^0-9.]', '') AS DOUBLE) AS price,
        NULLIF(TRIM(raw_payload:description::STRING), '') AS description,
        raw_payload:source_url::STRING AS source_url,
        COALESCE(raw_payload:source::STRING, 'unknown') AS source_system,
        ingested_at
    FROM raw_source
    WHERE COALESCE(raw_payload:restaurant_id::STRING, raw_payload:place_id::STRING) IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY
            COALESCE(raw_payload:restaurant_id::STRING, raw_payload:place_id::STRING),
            TRIM(
                REGEXP_REPLACE(
                    REGEXP_REPLACE(LOWER(TRIM(raw_payload:dish_name::STRING)), '^new\\s+|[®™]', ''),
                    '\\s+',
                    ' '
                )
            )
        ORDER BY
            CASE WHEN TRY_CAST(REGEXP_REPLACE(raw_payload:price::STRING, '[^0-9.]', '') AS DOUBLE) IS NOT NULL THEN 0 ELSE 1 END,
            CASE WHEN NULLIF(TRIM(raw_payload:description::STRING), '') IS NOT NULL THEN 0 ELSE 1 END,
            ingested_at DESC
    ) = 1
)

SELECT * FROM parsed_menu_items