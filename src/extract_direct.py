"""
Direct Restaurant Menu API Upload
"""

from kafka_producer import MenuKafkaProducer

class DirectRestaurant:
    def __init__(self, restaurant_list: list):
        self.restaurant_list = restaurant_list
        self.producer = MenuKafkaProducer()

    def run_ingestion(self):
        for restaurant in self.restaurant_list:
            restaurant_payload = restaurant.copy()
            menu_items = restaurant_payload.pop('menu_items', [])
            restaurant_payload['source'] = 'direct'
            self.producer.publish_event('raw_restaurants_events',restaurant_payload['id'],restaurant_payload)
            for item in menu_items:
                item_payload = item.copy()
                item_payload['source'] = 'direct'
                item_payload['restaurant_id'] = restaurant_payload['id']
                self.producer.publish_event('raw_menu_items_events',restaurant_payload['id'],item_payload)
        self.producer.flush()

if __name__ == "__main__":
    rlist = [{'id':'direct_01','name':'direct_name','cuisine':'direct_cuisine','location_name':'direct_location','latitude':34.0734,'longitude':-117.9171, 'menu_items': [{'id':'dish_01','dish_name':'direct_dish','category':'direct_category','price':18.50,'image_url':'direct_image'}]}]
    extractor = DirectRestaurant(rlist)
    extractor.run_ingestion()
    
