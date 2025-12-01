from ingestion.base_scraper import BaseScraper
from ingestion.scraper_config import JUSTJOINIT_CONFIG
import requests
import json
import math
import time
import datetime


class JustJoinItScraper(BaseScraper):
    def __init__(self):
        super().__init__(
            service_name=JUSTJOINIT_CONFIG["service_name"],
            url=JUSTJOINIT_CONFIG["url"],
            headers=JUSTJOINIT_CONFIG["headers"],
            body=JUSTJOINIT_CONFIG["body"],
            method=JUSTJOINIT_CONFIG["method"],
        )

    def get_data_from_api(self, limit_pages=None):
        """
        pageSize - ilość unikalnych ofert w odpowiedzi
        postings - API zwraca wszystkie warianty lokalizacji dla ilości ofert z pageSize

        :return:
        """
        max_page = 1
        current_page = 1
        grid = 100

        metadata = {"run_id": str(self.uuid)}

        while current_page <= max_page:
            if current_page == 1:
                url_iteration = str(self.url)
            else:
                params = {"from": (current_page - 1) * grid}
                url_iteration = str(self.url.update_query(**params))

            metadata["date_scraped"] = datetime.datetime.now().strftime(
                "%Y%m%d %H:%M:%S"
            )
            metadata["page"] = current_page
            try:
                response = requests.request(
                    method=self.method,
                    url=url_iteration,
                    headers=self.headers,
                    data=json.dumps(self.body),
                )
                response_json = response.json()
                # print(json.dumps(response_json, indent=4))    # debug
            except (requests.exceptions.RequestException, ValueError) as e:
                print(e)
                return

            if limit_pages:
                max_page = limit_pages
            else:
                max_page = math.ceil(response_json["meta"]["totalItems"] / grid)

            count = response_json["meta"]["totalItems"]
            print(
                f"[scraper_{self.service_name}] Page: {current_page}/{max_page} Response: {response.status_code} Count: {count} Offers: {len(response_json['data'])}"
            )

            # self.save_data_to_json(response_json["data"], current_page)
            self.save_data_to_mongo(response_json["data"], metadata, self.service_name)
            time.sleep(5)
            current_page += 1


if __name__ == "__main__":
    scraper = JustJoinItScraper()
    scraper.get_data_from_api(limit_pages=2)
