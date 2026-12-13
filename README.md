# Uber ride analytics on Azure

A FastAPI app generates simulated ride bookings and sends them to Azure Event Hubs. A Databricks Lakeflow pipeline combines those events with **2,000 historical rides**, enriches them with six lookup tables, and builds a Delta model for fare, trip and payment analysis.

[Pipeline source](Code_Files/) | [Sample data](Data/) | [Azure and Databricks](#azure-resources-and-databricks-tables) | [Setup](#run-the-project) | [Example analysis](#average-fare-by-pickup-city)

## Project architecture

![Live bookings and historical files converge in Databricks Spark to produce a star schema](architecture.png)

The upper path streams bookings through Azure Event Hubs. The lower path uses Azure Data Factory to copy files from GitHub into Azure Storage, shown by the cylinder labeled `EventHub` in the diagram.

## Batch ingestion with Azure Data Factory

![Azure Data Factory pipeline with the files_array lookup feeding ForEachFile and its HTTP_Ingestion copy activity](docs/adf-ingestion.png)

The iles_array lookup supplies a list of files. ForEachFile runs the HTTP_Ingestion copy activity for each entry. This lets one pipeline handle the historical rides and all six reference files.

Before running the copy, check the source and destination names against [Data](Data/). The [example file list](files_array.json) uses map_rides and map_types where the bronze notebook expects ulk_rides.json and map_vehicle_types.json.

## From booking to fact table

![Databricks pipeline graph showing Event Hubs and bulk rides converging at staging, six reference tables, and seven output tables](docs/pipeline.png)

| Stage | What happens | Implementation |
| --- | --- | --- |
| Capture | A booking sends a JSON event. The Kafka reader keeps the payload in `rides_raw`. | [FastAPI](api.py) / [Event Hubs reader](Code_Files/ingest.py) |
| Stage | Two append flows load historical records and parsed events into `stg_rides`. | [PySpark flows](Code_Files/silver.py) |
| Enrich | Six left joins add city, vehicle make and type, payment method, ride status and cancellation reason. The stream uses a three-minute booking-time watermark. | [Spark SQL](Code_Files/silver_obt.sql) |
| Model | Auto CDC flows populate the fare and trip measures in `fact` and maintain six dimensions. | [Model definitions](Code_Files/model.py) |

## Azure resources and Databricks tables

The two ingestion paths meet in `stg_rides`. Azure Data Factory copies historical rides and lookup files into Azure Storage for the bronze notebook. Event Hubs carries live bookings to `rides_raw`.

<details>
<summary>View the three Azure resources in East US</summary>

![Azure portal showing Data Factory, the storage account and the Event Hubs namespace in East US](docs/azure-resources.png)

</details>

<details>
<summary>Explore all 18 tables in the Databricks catalog</summary>

The `uber.bronze` schema holds the full pipeline, including the tables used for analytics.

| Purpose | Tables |
| --- | --- |
| Batch inputs (7) | `bulk_rides` and six `map_*` lookup tables |
| Ingestion and enrichment (3) | `rides_raw`, `stg_rides`, `silver_obt` |
| Location history input (1) | `dim_location_view` feeds the Type 2 change tracking flow |
| Analytics (7) | `fact`, `dim_booking`, `dim_driver`, `dim_location`, `dim_passenger`, `dim_payment`, `dim_vehicle` |

![Databricks Catalog Explorer showing all 18 tables under uber.bronze](docs/databricks-catalog.png)

</details>

## Average fare by pickup city

Which cities have the highest average recorded fare? This query groups rides by the **current** city label. The location dimension keeps previous versions, so the join selects only the open version for each city ID.

```sql
SELECT
    city.pickup_city,
    city.state,
    COUNT(*) AS ride_count,
    ROUND(AVG(rides.total_fare), 2) AS avg_fare,
    ROUND(SUM(rides.tip_amount), 2) AS total_tips
FROM uber.bronze.fact AS rides
LEFT JOIN uber.bronze.dim_location AS city
    ON rides.pickup_city_id = city.pickup_city_id
    AND city.__END_AT IS NULL
GROUP BY city.pickup_city, city.state
ORDER BY avg_fare DESC;
```

<details>
<summary>Explore the dimension flows and change tracking</summary>

![Detail of the Databricks flows from silver_obt through intermediate views to the fact and dimension tables](docs/model.png)

- **Type 2** - `dim_location` tracks versions by pickup city ID and `city_updated_at`. A new version reaches the model when an enriched ride carries the changed lookup value.
- **Type 1** - `dim_passenger`, `dim_driver`, `dim_vehicle`, `dim_payment` and `dim_booking` each keep a single row per key. The source views deduplicate by ID, so later changes to an existing ID can be discarded.

</details>

## Run the project

### 1. Load the sample data

Create the `uber` catalog and `bronze` schema in Databricks. Upload all seven [JSON files](Data/) to one Azure Blob Storage folder. In the Databricks secret scope `uber`, set `storage-base-url` to the folder URL without query parameters and `storage-sas` to a read-only SAS token.

Run the [bronze notebook](Code_Files/bronze_adls.ipynb). It refreshes the six mapping tables and creates `bulk_rides` on the first run. Keep the `updated_at` field when editing city records.

### 2. Start the Databricks pipeline

Create an Azure Event Hub and a Lakeflow Spark Declarative Pipeline targeting `uber.bronze`. Add the four Python and SQL source files listed in the [pipeline guide](Code_Files/readme.md). Configure these Spark settings for the reader.

| Setting | Value |
| --- | --- |
| `eventhub_namespace` | Namespace name without the service domain |
| `eventhub_name` | Event hub name, such as `ubertopic` |
| `connecting_string` | Secret-backed Event Hubs connection string with Listen access |

Start an update. Once the bulk load finishes, check the row count in `uber.bronze.stg_rides`. A fresh run with an empty event hub should stage 2,000 rows.

### 3. Send a live booking

Use Python 3.12 and [uv](https://docs.astral.sh/uv/). Create a local `.env` file in the repository root with the producer settings.

```dotenv
CONNECTION_STRING=<Event Hubs connection string with Send access>
EVENT_HUBNAME=ubertopic
```

```sh
uv sync --locked
uv run uvicorn api:app --reload
```

Open [the booking app](http://127.0.0.1:8000/) and submit a ride. For a triggered pipeline, start another update. Find the confirmation number in `uber.bronze.stg_rides` and follow its `ride_id` into `uber.bronze.fact`.
