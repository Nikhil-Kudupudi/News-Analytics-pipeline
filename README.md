# News analytics pipeline

Ingests news headlines from NewsAPI, publishes them to Kafka, and consumes them with Spark
Structured Streaming, which parses each topic against its own schema and writes JSON to S3.
Airflow orchestrates the fetch-and-publish side.

```
NewsAPI ──Airflow──→ Kafka topics ──Spark Structured Streaming──→ S3 (JSON, one prefix per topic)
         (@daily)     news-*          subscribePattern "news-.*"
```

## What runs

| Piece | Where |
|---|---|
| **Airflow DAG** `RawDataingestionPipeline` — fetch NewsAPI, publish to Kafka | `dags/fetch_dag.py` |
| **Kafka** producer and consumer | `kafka/producer.py`, `kafka/consumer.py` |
| **Spark Structured Streaming** — reads `news-.*`, parses per-topic schemas, writes to S3 with checkpointing | `spark_Streaming/spark_consumer.py` |
| **Per-topic schemas** — `getEverything`, `getTopHeadlines`, `getTopSources` | `spark_Streaming/models/` |
| **Snowflake connector** | `snowflake/snowflake_connector.py` |
| **FastAPI service** | `apis/app.py` |
| **Airflow stack** — Postgres, Redis, scheduler, worker, triggerer | `docker-compose.yaml` |
| **Prefect flows** (a parallel orchestration experiment) | `prefect_flows/` |

## What is not built

This section exists because the README used to claim otherwise, and an overstated stack is worse
than a short one.

- **No sentiment analysis.** There is no NLP anywhere in the repo — no VADER, TextBlob, NLTK,
  spaCy or transformers. `apis/app.py` is titled "News Sentiment API" but computes no sentiment.
  The pipeline moves headlines; it does not score them.
- **No dbt models.** A `dbt_project/` existed but was 100% `dbt init` scaffold —
  `my_first_dbt_model.sql`, `models/example/`, and `.gitkeep` in every other directory. It has been
  removed rather than left as decoration. There is also nothing for dbt to model yet: Spark writes
  JSON to S3, not to a warehouse table.
- **No Streamlit dashboard.** Mentioned in the old README, never written.
- **No Delta Lake.** Output is plain JSON on S3.
- **Snowflake is connected but not in the flow.** `snowflake_connector.py` works and
  `spark_Streaming/getData.py` imports it, but the streaming write path goes to S3 and stops there.

### The honest next step

S3 → Snowflake load, then dbt on top of that. Until headlines land in a warehouse table, dbt has no
input, which is why the scaffold never grew past `dbt init`.

## Running it

```bash
cp config.conf.example config/config.conf   # the loader reads config/config.conf
docker compose up airflow-init
docker compose up
```

`config/config.conf` is gitignored (`*.conf`), so credentials stay out of the repo. The example file
only has the `news_api` section; the code also reads these sections and keys (add them yourself):
`aws` (`aws_access_key_id`, `aws_secret_access_key`, `region`, `bucket_name`), `kafka`
(`bootstrap.servers`, `group.id`, `auto.offset.reset`), `topics` (`getEverything`, `getTopHeadlines`,
`getTopSources`) and `snowflake` (`account`, `user`, `password`, `database`, `schema`, `warehouse`, `role`).

The compose file starts only the Airflow stack; it has no Kafka broker, so bring your own.

Then, with a Kafka broker reachable at `bootstrap.servers`:

```bash
python kafka/producer.py                     # publish headlines
python spark_Streaming/spark_consumer.py     # consume, parse, write to S3
```

Airflow is at `localhost:8080`; enable `RawDataingestionPipeline` to run the fetch on a schedule.

## Layout

```
dags/fetch_dag.py            Airflow: fetch NewsAPI -> publish to Kafka
pipelines/tasks/             the task bodies those DAGs call
kafka/                       producer and consumer
spark_Streaming/
  spark_consumer.py          Kafka -> parse -> S3
  schemas.py, models/        one schema per NewsAPI endpoint
snowflake/                   connector (not yet in the streaming path)
apis/app.py                  FastAPI service
aws_files/, utils/           S3 helpers, config loader
prefect_flows/               parallel orchestration experiment
```

## Notes

- Spark output and checkpoint state under `files/` used to be committed. They are gitignored now —
  checkpoint state is machine-specific and would make a clone resume from someone else's offsets.
- Two orchestrators are present. Airflow is the one wired to the ingestion DAG; `prefect_flows/`
  was an experiment and is not required to run the pipeline.
