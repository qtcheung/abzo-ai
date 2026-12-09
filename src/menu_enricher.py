from dish_image_agent import is_complete_menu_dish

class MenuEnricher:
    def __init__(self):
        self.cuisine_menu_templates = {
                    'cuisine':'cuisine',
                    'disn_name':'dish_name',
                    'category':'category',
                    'price':'price',
                    'image_url':'image_url'
        }
        
    def generate_menu_items (self, restaurant_id: str, cuisine_text: str, source: str ):
        enriched_menus = []
        cuisine_lower = (cuisine_text or '').lower()
        matched_templates = self.cuisine_menu_templates['default']
        for key in self.cuisine_menu_templates:
            if key != 'default' and key in cuisine_lower:
                matched_templates = self.cuisine_menu_templates[key]
                break
            else:
                for idx, template in enumerate(matched_templates, start=1):
                    item = template.copy():
                    item['id'] = f"{restaurant_id}_dish_{item}"
                    item['restaurant_id'] = restaurant_id
                    item['source']: source
                    item['is_estimated']:True
                    enriched_menus.append(item)
                    return enriched_menus

