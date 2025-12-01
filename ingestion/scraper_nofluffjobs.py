from ingestion.base_scraper import BaseScraper
from ingestion.scraper_config import NOFLUFFJOBS_CONFIG

class NoFluffJobsScraper(BaseScraper):
    def __init__(self):
        super().__init__(
            service_name=NOFLUFFJOBS_CONFIG['service_name'],
            url=NOFLUFFJOBS_CONFIG['url'],
            headers=NOFLUFFJOBS_CONFIG['headers'],
            body=NOFLUFFJOBS_CONFIG['body'],
            method=NOFLUFFJOBS_CONFIG['method'],
        )

if __name__ == "__main__":
    scraper = NoFluffJobsScraper()
    scraper.get_data_from_api(limit_pages=2)
