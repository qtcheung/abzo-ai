# Abzo AI — FlutterFlow MVP Specification

## 1. Pages (5)
- `FoodDiscoveryHome`: Main discovery & swipe screen displaying nearby dishes (`filteredDishes`, `currentDish`) via `CravingCard` and `BottomNav`.
- `PriceComparisonPage`: Compares dish prices across local restaurants and regional benchmarks using `ComparisonRow` and `DishTile`.
- `RegionalCheatSheetDetails`: Displays regional benchmark dish details using `RegionalItem` and `SectionHeader`.
- `SavedCravings`: Displays user-saved dishes (`filteredSaved`, backed by `saved_cravings`) using `CravingItem`.
- `Settings`: App preferences and search radius controls using `SettingRow`, `SwitchComponent`, `TextField`, and `Button`.

## 2. Reusable Components (12)
- `CravingCard`: Primary swipe/discovery card (`FoodDiscoveryHome`) rendering dish photo (`image_url`), `dish_name`, price, restaurant/distance metadata, and save/skip actions.
- `DishTile`: Compact dish list tile displaying `image_url` thumbnail, `dish_name`, `category`, and `price`.
- `CravingItem`: Saved dish row (`SavedCravings`) displaying `image_url` thumbnail, `dish_name`, and unsave action.
- `ComparisonRow`: Side-by-side restaurant vs. `benchmark_price` row (`PriceComparisonPage`) with optional `image_url` thumbnail.
- `RegionalItem`: Regional benchmark highlight card (`RegionalCheatSheetDetails`).
- `BottomNav` & `NavItem`: Persistent bottom navigation bar across primary pages.
- `SectionHeader`, `SettingRow`, `SwitchComponent`, `TextField`, `Button`: Shared layout and form controls.

## 3. Data Types / App State Structs (3)
- `currentDish`: Active dish struct bound to the top card / detail drawer (`menu_item_id`, `dish_name`, `price` / `benchmark_price`, `category`, `dietary_flags`, `description`, `image_url`, `restaurant_name`, `distance_miles`).
- `filteredDishes`: `List<currentDish>` populated by `get_nearby_swiper_feed(user_lat, user_lng, max_distance_miles)` or `swiper_feed`.
- `filteredSaved`: `List<currentDish>` populated from `saved_cravings` joined with `menu_items`.

## 4. Supabase Backend Contract
- **Tables & Views:** `restaurants`, `menu_items` (includes `image_url`), `swiper_feed` (includes `image_url`), `saved_cravings`.
- **RPC Functions:** `get_nearby_swiper_feed(user_lat, user_lng, max_distance_miles)`, `get_nearby_restaurants`.
- **Current MVP Gap:** Ensure `get_nearby_swiper_feed` returns `image_url`, refresh Supabase schema in FlutterFlow (`Settings -> Integrations -> Supabase -> Update Schema`), and bind `image_url` with a null-safe fallback placeholder across `CravingCard`, `DishTile`, `CravingItem`, and `ComparisonRow`.