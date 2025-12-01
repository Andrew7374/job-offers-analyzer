from ingestion.base_scraper import BaseScraper
from ingestion.scraper_config import SOLIDJOBS_CONFIG
import requests
import time


class SolidJobsScraper(BaseScraper):
    def __init__(self):
        super().__init__(
            service_name=SOLIDJOBS_CONFIG["service_name"],
            url=SOLIDJOBS_CONFIG["url"],
            headers=SOLIDJOBS_CONFIG["headers"],
            body=SOLIDJOBS_CONFIG["body"],
            method=SOLIDJOBS_CONFIG["method"],
        )

    def get_data_from_api(self):
        try:
            response = requests.request(
                method=self.method, url=self.url, headers=self.headers
            )
            response_json = response.json()
        except (requests.exceptions.RequestException, ValueError) as e:
            print(e)
            return

        print(
            f"[scraper_{self.service_name}] Response: {response.status_code} Offers: {len(response_json)}"
        )

        self.save_data_to_json(response_json, 1)
        time.sleep(5)


if __name__ == "__main__":
    scraper = SolidJobsScraper()
    scraper.get_data_from_api()
