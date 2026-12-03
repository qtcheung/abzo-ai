WITH restaurants AS (
    SELECT * FROM {{ ref('silver_restaurants') }}
),

menu_stats AS (
    SELECT
        restaurant_id,
        COUNT(*) AS total_dishes,
        COUNT(price) AS priced_dishes_count,
        COUNT(DISTINCT category) AS category_count,
        ROUND(MIN(price), 2) AS min_price,
        ROUND(AVG(price), 2) AS avg_price,
        ROUND(MAX(price), 2) AS max_price,
        MAX(ingested_at) AS last_menu_ingested_at
    FROM {{ ref('silver_menu_items') }}
    GROUP BY restaurant_id
)

SELECT
    r.restaurant_id,
    r.restaurant_name,
    r.address,
    r.cuisine,
    r.website_uri,
    r.rating,
    r.user_ratings_total,
    r.latitude,
    r.longitude,
    COALESCE(m.total_dishes, 0) AS total_dishes,
    COALESCE(m.priced_dishes_count, 0) AS priced_dishes_count,
    COALESCE(m.category_count, 0) AS category_count,
    m.min_price,
    m.avg_price,
    m.max_price,
    CASE WHEN COALESCE(m.total_dishes, 0) > 0 THEN TRUE ELSE FALSE END AS has_verified_menu,
    m.last_menu_ingested_at
FROM restaurants r
LEFT JOIN menu_stats m
    ON r.restaurant_id = m.restaurant_id