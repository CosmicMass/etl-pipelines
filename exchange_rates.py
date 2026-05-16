import httpx
from prefect import flow, task, get_run_logger
from datetime import datetime

@task
def fetch_exchange_rates():
    url = "https://www.tcmb.gov.tr/kurlar/today.xml"
    response = httpx.get(url)
    return response.text

@task
def parse_rates(xlm_text: str):
    import xml.etree.ElementTree as ET
    root = ET.fromstring(xlm_text)

    rates = {}
    for currency in root.findall("Currency"):
        code = currency.get("CurrencyCode")
        if code in ["USD", "EUR"]:
            element = currency.find("ForexSelling")
            if element is not None and element.text is not None:
                rates[code] = float(element.text)

    return rates

@task
def report_rates(rates: dict):
    logger = get_run_logger()
    today = datetime.now().strftime("%d.%m.%Y")
    logger.info(f"TCMB Doviz Kurlari - {today}")
    logger.info(f"USD: {rates.get('USD', 'N/A')} TL")
    logger.info(f"EUR: {rates.get('EUR', 'N/A')} TL")

@task
def save_rates(rates: dict):
    import csv
    from pathlib import Path

    today = datetime.now().strftime("%Y-%m-%d")
    file_path = Path(f"exchange_rates_{today}.csv")

    if file_path.exists():
        logger = get_run_logger()
        logger.info(f"File {file_path} already exists. Skipping save.")
        return
    
    with open(file_path, mode="w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["date", "USD", "EUR"])
        writer.writeheader()
        writer.writerow({
            "date": today,
            "USD": rates.get("USD", "N/A"),
            "EUR": rates.get("EUR", "N/A")
        })

@flow(name="exchange_rates")
def exchange_rates_flow():
    xlm_text = fetch_exchange_rates()
    rates = parse_rates(xlm_text)
    report_rates(rates)
    save_rates(rates)

if __name__ == "__main__":
    exchange_rates_flow()