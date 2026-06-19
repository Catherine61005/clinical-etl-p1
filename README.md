
# Clinical ETL Pipeline (P1)

Implements only the PRD P1 scope:
- CSV ingestion
- Data transformation
- Clinical validation
- SQLite loading
- Audit logging
- Quality reports

## Setup

python -m venv venv

Windows:
venv\Scripts\activate

Linux/macOS:
source venv/bin/activate

pip install -r requirements.txt

## Run

python etl.py --input data/01_phc_opd_register_dirty.csv --db phc.db

## Test

pytest -v
