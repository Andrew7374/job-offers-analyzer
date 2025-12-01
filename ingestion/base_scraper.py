import datetime
import json
from yarl import URL
import uuid
import os
from abc import ABC, abstractmethod
from pymongo import MongoClient, errors


class BaseScraper(ABC):
    def __init__(self, service_name, url, headers, method, body):
        self.service_name = service_name
        self.url = URL(url)
        self.headers = headers
        self.method = method
        self.body = body
        self.uuid = uuid.uuid4()

    def save_data_to_json(self, json_obj, page):
        base_path = f'scraped_data/{self.service_name}/{datetime.datetime.now().strftime("%Y%m%d")}/{self.uuid}'
        os.makedirs(base_path, exist_ok=True)
        target_dir = os.path.join(base_path, f"data_p{page}.json")
        print("Saving to file: " + target_dir)
        with open(target_dir, "w") as file:
            file.write(json.dumps(json_obj))

    def save_data_to_mongo(self, offers, metadata, source):
        client = MongoClient("mongodb://admin:secret@localhost:27017/")
        try:
            db = client["job_offers"]
            collection = db["offers_raw"]

            insert_data = {"source": source, "raw_data": offers, "metadata": metadata}
            result = collection.insert_one(insert_data)
            print(f"Saved {len(offers)} offers to db. Result: {result.inserted_id}")
        except errors.PyMongoError as e:
            print(e)
        except Exception as e:
            print(e)

    @abstractmethod
    def get_data_from_api(self):
        pass
