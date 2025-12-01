import datetime
import requests
import json
from yarl import URL
import time
import uuid
import os

class BaseScraper:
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
        target_dir = os.path.join(base_path, f'data_p{page}.json')
        print('Saving to file: ' + target_dir)
        with open(target_dir, 'w') as file:
            file.write(json.dumps(json_obj))

    def save_data_to_mongo(self):
        pass

    def get_data_from_api(self, limit_pages=None):
        """
        pageSize - ilość unikalnych ofert w odpowiedzi
        postings - API zwraca wszystkie warianty lokalizacji dla ilości ofert z pageSize

        :return:
        """
        max_page = 1
        current_page = 1

        while current_page <= max_page:
            if current_page == 1:
                url_iteration = str(self.url)
            else:
                url_iteration = str(self.url.update_query(pageTo=current_page))

            try:
                response = requests.request(method=self.method, url=url_iteration, headers=self.headers, data=json.dumps(self.body))
                response_json = response.json()
                # print(json.dumps(response_json, indent=4))    # debug
            except (requests.exceptions.RequestException, ValueError) as e:
                print(e)
                return

            if limit_pages:
                max_page = limit_pages
            else:
                max_page = response_json['totalPages']

            count = response_json['totalCount']
            print(f"[scraper_{self.service_name}] Page: {current_page}/{max_page} Response: {response.status_code} Count: {count} Offers: {len(response_json['postings'])}")

            self.save_data_to_json(response_json['postings'], current_page)
            time.sleep(5)
            current_page += 1
