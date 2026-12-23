Processes 250,000 prescription claims in chunks of 10,000 rows, quarantines bad rows and loads sales totals by territory and drug code into a database.

Run (from the project folder)
pip install -r requirements.txt
python src/generate_sample_claims.py
python src/chunked_claims_processor.py
PostgreSQL

Add your credentials in config/settings.ini. If it cannot connect, SQLite is used.

Results with the sample data
Input rows: 250,000
Valid rows: 242,410
Quarantined rows: 7,590
Territory summary rows: 20