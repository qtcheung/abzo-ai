WITH items AS (
    SELECT * FROM {{ ref('silver_menu_items') }}
),

restaurants AS (
    SELECT * FROM {{ ref('silver_restaurants') }}
),

dish_images AS (
    SELECT
        normalized_dish_name,
        image_url,
        image_source
    FROM {{ source('bronze', 'canonical_dish_images') }}
)

SELECT
    i.menu_item_id,
    i.restaurant_id,
    r.restaurant_name,
    r.cuisine,
    r.address,
    r.rating AS restaurant_rating,
    r.latitude,
    r.longitude,
    r.website_uri,
    i.dish_name,
    i.cleaned_dish_name,
    i.category,
    i.description,
    i.price,
    i.price_tier,
    i.source_url,
    i.source_system,
    img.image_url,
    img.image_source,
    i.ingested_at
FROM items i
INNER JOIN restaurants r
    ON i.restaurant_id = r.restaurant_id
LEFT JOIN dish_images img
    ON TRIM(REGEXP_REPLACE(
        REGEXP_REPLACE(
            REGEXP_REPLACE(
                REGEXP_REPLACE(LOWER(COALESCE(i.cleaned_dish_name, i.dish_name)), '\\([^)]*\\)', ' '),
                '\\b(lunch|dinner|special|combo|small|medium|large|regular|side|kids)\\b', ' '
            ),
            '[^a-z0-9\\s]', ' '
        ),
        '\\s+', ' '
    )) = img.normalized_dish_name