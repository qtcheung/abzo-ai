WITH items AS (
    SELECT * FROM {{ ref('stg_menu_items') }}
),

restaurants AS (
    SELECT restaurant_id, restaurant_name FROM {{ ref('silver_restaurants') }}
),

cleaned AS (
    SELECT
        i.menu_item_id,
        i.restaurant_id,
        COALESCE(r.restaurant_name, i.restaurant_name) AS restaurant_name,
        i.dish_name,
        i.cleaned_dish_name,
        INITCAP(COALESCE(NULLIF(TRIM(i.category), ''), 'Uncategorized')) AS category,
        CASE
            WHEN i.price IS NOT NULL AND i.price > 0 AND i.price <= 500 THEN ROUND(i.price, 2)
            ELSE NULL
        END AS price,
        CASE
            WHEN i.price IS NULL OR i.price <= 0 THEN 'Unpriced'
            WHEN i.price < 12 THEN '$'
            WHEN i.price <= 22 THEN '$$'
            ELSE '$$$'
        END AS price_tier,
        i.description,
        i.source_url,
        i.source_system,
        i.ingested_at
    FROM items i
    INNER JOIN restaurants r
        ON i.restaurant_id = r.restaurant_id
)

SELECT * FROM cleaned
