import datetime
import requests
import json
from yarl import URL
import time
import uuid
import os
from abc import ABC, abstractmethod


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

    def save_data_to_mongo(self):
        pass

    @abstractmethod
    def get_data_from_api(self):
        pass
