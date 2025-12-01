import datetime
from ingestion.base_scraper import BaseScraper
from ingestion.scraper_config import NOFLUFFJOBS_CONFIG
import requests
import json
import time


class NoFluffJobsScraper(BaseScraper):
    def __init__(self):
        super().__init__(
            service_name=NOFLUFFJOBS_CONFIG["service_name"],
            url=NOFLUFFJOBS_CONFIG["url"],
            headers=NOFLUFFJOBS_CONFIG["headers"],
            body=NOFLUFFJOBS_CONFIG["body"],
            method=NOFLUFFJOBS_CONFIG["method"],
        )

    def get_data_from_api(self, limit_pages=None):
        """
        Objaśnienie logiki API:
        pageSize - ilość unikalnych ofert w odpowiedzi (default: 20)
        postings - API zwraca wszystkie warianty lokalizacji dla ilości ofert z pageSize np. 168
        """
        max_page = 1
        current_page = 1

        metadata = {"run_id": str(self.uuid)}

        while current_page <= max_page:
            if current_page == 1:
                url_iteration = str(self.url)
            else:
                url_iteration = str(self.url.update_query(pageTo=current_page))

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
                max_page = response_json["totalPages"]

            count = response_json["totalCount"]
            print(
                f"[scraper_{self.service_name}] Page: {current_page}/{max_page} Response: {response.status_code} Count: {count} Offers: {len(response_json['postings'])}"
            )

            # self.save_data_to_json(response_json['postings'], current_page)
            self.save_data_to_mongo(
                response_json["postings"], metadata, self.service_name
            )
            time.sleep(5)
            current_page += 1


if __name__ == "__main__":
    scraper = NoFluffJobsScraper()
    scraper.get_data_from_api(limit_pages=2)
