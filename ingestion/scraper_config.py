NOFLUFFJOBS_CONFIG = {
    "service_name": "nofluffjobs",
    "url": "https://nofluffjobs.com/api/search/posting?withSalaryMatch=true&pageTo=1&pageSize=20&salaryCurrency=PLN&salaryPeriod=month&region=pl&language=pl-PL",
    "headers": {
        "Accept": "application/json, text/plain, */*",
        "Content-Type": "application/infiniteSearch+json",
        "User-Agent": "Python learning project",
    },
    "body": {
        "criteria": "",
        "url": {"searchParam": "data"},
        "rawSearch": "data",
        "pageSize": 20,
        "withSalaryMatch": True,
    },
    "method": "POST",
}

JUSTJOINIT_CONFIG = {
    "service_name": "justjoinit",
    "url": "https://api.justjoin.it/v2/user-panel/offers/by-cursor?categories[]=19&cityRadiusKm=30&currency=pln&from=0&itemsCount=100&orderBy=DESC&sortBy=published",
    "headers": {"Accept": "application/json", "User-Agent": "Python learning project"},
    "body": {},
    "method": "GET",
}

SOLIDJOBS_CONFIG = {
    "service_name": "solidjobs",
    "url": "https://solid.jobs/api/offers?division=it&sortOrder=default",
    "headers": {
        "Accept": "application/vnd.solidjobs.jobofferlist+json, application/json, text/plain, */*",
        "Content-Type": "application/vnd.solidjobs.jobofferlist+json; charset=UTF-8",
        "User-Agent": "Python learning project",
    },
    "body": {},
    "method": "GET",
}
