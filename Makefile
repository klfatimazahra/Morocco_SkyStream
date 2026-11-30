.PHONY: init up down logs trigger seed-airports silver-ui clean

init:
	@test -f .env || cp .env.example .env
	@mkdir -p data/minio data/duckdb

up: init
	docker compose up --build -d

down:
	docker compose down

logs:
	docker compose logs -f airflow streamlit

trigger:
	docker exec airflow airflow dags trigger 01_bronze_ingest_opensky

seed-airports:
	python3 scripts/fetch_airports.py

silver-ui:
	@echo "Opening DuckDB Browser UI at http://localhost:4213 ..."
	@echo "Run in a SQL cell: INSTALL httpfs; LOAD httpfs; CREATE SECRET (TYPE s3, KEY_ID 'minioadmin', SECRET 'minioadmin', ENDPOINT 'localhost:9000', URL_STYLE 'path', USE_SSL false); CREATE VIEW silver_observations AS SELECT * FROM read_parquet('s3://lakehouse/silver/observations/**/*.parquet', hive_partitioning=true);"
	duckdb -ui

clean:
	docker compose down -v
	rm -rf data/minio/* data/duckdb/*