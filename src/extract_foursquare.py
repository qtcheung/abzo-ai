import os, requests
from dotenv import load_dotenv
from kafka_producer import MenuKafkaProducer

class FoursquarePlacesExtractor:
    def __init__(self):
        load_dotenv()
        self.api_key = os.getenv('FOURSQUARE_API_KEY')
        if not self.api_key:
            raise ValueError("Missing FOURSQUARE_API_KEY in .env")
        self.producer = MenuKafkaProducer()

    def fetch_nearby_restaurants (self, latitude: float, longitude: float, radius_meters: int=3000):
        url = "https://places-api.foursquare.com/places/search"
        headers = {
            'Authorization': f'Bearer {self.api_key}',
            'X-Places-Api-Version': '2025-06-17',
            'Accept': 'application/json'
        }
        params = {
            'll': f"{latitude},{longitude}",
            'radius': radius_meters,
            'categories': '13065',
            'limit': 10
        }
        response = requests.get(url,headers=headers,params=params)
        response.raise_for_status()
        return response.json().get('results',[])

    def run_ingestion(self, latitude: float, longitude: float):
        places = self.fetch_nearby_restaurants(latitude,longitude)
        for place in places:
            place['source'] = 'foursquare'
            fsq_place_id = place.get('fsq_place_id')
            if fsq_place_id:
                self.producer.publish_event('raw_restaurants_events',fsq_place_id,place)
        self.producer.flush()

if __name__ == "__main__":
    extractor = FoursquarePlacesExtractor()
    extractor.run_ingestion(34.0511, -117.9511)
        
