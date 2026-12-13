# Databricks source guide

Run [bronze_adls.ipynb](bronze_adls.ipynb) separately to seed the Delta tables. Include these four files in the pipeline.

1. [ingest.py](ingest.py) reads the Event Hubs Kafka endpoint.
2. [silver.py](silver.py) defines the ride schema and both append flows.
3. [silver_obt.sql](silver_obt.sql) joins the ride stream to static mappings.
4. [model.py](model.py) defines the Auto CDC targets.

Use [silver_obt.ipynb](silver_obt.ipynb) interactively to inspect the schema, explore joins and compare current and historical city matches. See [setup instructions](../README.md#run-the-project) for configuration.
