.PHONY: setup sample batch dashboard kafka topic producer consumer test validate down
setup:
	bash setup.sh
sample:
	.venv/bin/python scripts/make_sample_data.py --rows-per-month 2000
batch:
	.venv/bin/python -m taxi_pipeline.cli batch
batch-sample:
	.venv/bin/python -m taxi_pipeline.cli batch --sample-rows 20000
validate:
	.venv/bin/python -m taxi_pipeline.cli validate

dashboard:
	.venv/bin/streamlit run dashboard/app.py
kafka:
	docker compose --profile streaming up -d

topic:
	.venv/bin/python -m streaming.create_topic
producer:
	.venv/bin/python -m streaming.producer --rate 20
consumer:
	.venv/bin/python -m streaming.consumer

test:
	.venv/bin/pytest -q

down:
	docker compose --profile streaming down
