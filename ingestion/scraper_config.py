NOFLUFFJOBS_CONFIG = {
    "service_name": "nofluffjobs",
    "url": "https://nofluffjobs.com/api/search/posting?withSalaryMatch=true&pageTo=1&pageSize=20&salaryCurrency=PLN&salaryPeriod=month&region=pl&language=pl-PL",
    "headers": {
        "Accept": "application/json, text/plain, */*",
        "Content-Type": "application/infiniteSearch+json",
        "User-Agent": "Python learning project"
    },
    "body": {
        "criteria": "",
        "url": {"searchParam": "data"},
        "rawSearch": "data",
        "pageSize": 20,
        "withSalaryMatch": True
    },
    "method": "POST"
}

JUSTJOINIT_CONFIG = {
    "service_name": "justjoinit",
    "url": "https://justjoin.it/api/offers",
    "headers": {
        "Accept": "application/json",
        "User-Agent": "Python learning project"
    },
    "body": {},  # jeśli API wymaga POST z parametrami, wpisujesz tutaj
    "method": "GET"
}

SOLIDJOBS_CONFIG = {
    "service_name": "pracuj",
    "url": "https://api.pracuj.pl/offers",
    "headers": {
        "Accept": "application/json",
        "User-Agent": "Python learning project"
    },
    "body": {},
    "method": "GET"
}
