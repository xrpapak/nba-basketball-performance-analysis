PY := .venv/bin/python
DB := data/nba.duckdb
SOURCES := data/Seasons_Stats.csv data/Players.csv data/player_data.csv

.PHONY: all setup db queries quality clusters plots aging dashboard test clean

all: db queries quality clusters plots aging test

setup:
	python3 -m venv .venv
	.venv/bin/pip install -q --upgrade pip
	.venv/bin/pip install -q -r requirements.txt

db: $(DB)

$(DB): $(SOURCES) src/build_db.py src/config.py
	$(PY) -m src.build_db

queries: db
	$(PY) -m src.run_queries

quality: db
	$(PY) -m src.quality_checks

clusters: db
	$(PY) -m src.classify_clusters

plots: db
	$(PY) -m src.make_plots

aging: db
	$(PY) -m src.aging_curves

dashboard: db
	.venv/bin/streamlit run dashboard/app.py

test: db
	.venv/bin/pytest -q

clean:
	rm -f $(DB) $(DB).wal
	rm -rf reports/queries reports/figures .pytest_cache
