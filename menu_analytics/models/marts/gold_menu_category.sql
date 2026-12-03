WITH items AS (
    SELECT * FROM {{ ref('silver_menu_items') }}
),

restaurants AS (
    SELECT restaurant_id, restaurant_name, cuisine FROM {{ ref('silver_restaurants') }}
)

SELECT
    r.restaurant_id,
    r.restaurant_name,
    r.cuisine,
    i.category,
    COUNT(i.menu_item_id) AS total_items_in_category,
    COUNT(i.price) AS priced_items_in_category,
    ROUND(AVG(i.price), 2) AS average_item_price,
    ROUND(MAX(i.price), 2) AS most_expensive_item_price
FROM items i
INNER JOIN restaurants r
    ON i.restaurant_id = r.restaurant_id
GROUP BY
    r.restaurant_id,
    r.restaurant_name,
    r.cuisine,
    i.category