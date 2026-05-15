# ETL Pipelines

Automated data pipelines built with Prefect Cloud.

## Flows

### Exchange Rates
Fetches daily USD/EUR exchange rates from TCMB (Central Bank of Turkey) and logs them to Prefect Cloud.

- **Schedule:** Every day at 08:00 UTC
- **Source:** [TCMB](https://www.tcmb.gov.tr)
- **Stack:** Python, Prefect Cloud, httpx

## Setup

```bash
git clone https://github.com/CosmicMass/etl-pipelines.git
cd etl-pipelines
uv venv
.venv\Scripts\activate
uv pip install prefect
```

## Deployment

```bash
uvx prefect-cloud login
uvx prefect-cloud deploy exchange_rates.py:exchange_rates_flow \
    --from CosmicMass/etl-pipelines \
    --name daily-exchange-rates
uvx prefect-cloud schedule exchange_rates_flow/daily-exchange-rates "0 8 * * *"
```