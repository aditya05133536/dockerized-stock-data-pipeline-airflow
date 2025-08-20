# Dockerized Airflow → PostgreSQL Stock Pipeline

**How to run:**
1) Copy `.env.example` → `.env`, set `ALPHA_VANTAGE_API_KEY` and `SYMBOLS`.
2) `docker compose up -d --build`
3) Open Airflow UI http://localhost:8080 (admin/admin), unpause `stock_ingest_dag`.
4) Verify data:
   `docker exec -it $(docker ps -qf name=_db_) psql -U airflow -d stocks -c "SELECT * FROM stock_prices ORDER BY ts DESC LIMIT 20;"`

See chat for detailed explanations.
