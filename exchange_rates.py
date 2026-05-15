import httpx
from prefect import flow, task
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
            forex_selling = currency.find("ForexSelling").text
            rates[code] = float(forex_selling)

    return rates

@task
def report_rates(rates: dict):
    today = datetime.now().strftime("%d.%m.%Y")
    print(f"\n📊 TCMB Döviz Kurları - {today}")
    print(f"USD: {rates.get('USD', 'N/A')} TL")
    print(f"EUR: {rates.get('EUR', 'N/A')} TL")

@flow(name="exchange_rates")
def exchange_rates_flow():
    xlm_text = fetch_exchange_rates()
    rates = parse_rates(xlm_text)
    report_rates(rates)

if __name__ == "__main__":
    exchange_rates_flow()