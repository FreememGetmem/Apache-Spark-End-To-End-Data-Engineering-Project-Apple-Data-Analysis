# Apache Spark End-to-End Apple Data Analysis

An end-to-end Apache Spark/Databricks ETL project that demonstrates data ingestion, Unity Catalog and Delta Lake table creation, reusable reader and loader factories, transformations, and multiple analytical workflows. The project uses the sample customer, product, and transaction CSV files to identify customer purchasing patterns involving iPhone and AirPods.

> The source files are written in Databricks notebook (`# Databricks notebook source`) format and use Databricks-specific features such as `%run`, `%sql`, `display`, Unity Catalog, Volumes, DBFS, and Delta Lake. They are not ordinary standalone PySpark scripts.

## Project Overview

The pipeline covers:

- Loading CSV data into Spark DataFrames.
- Creating a temporary view and a persistent Delta table.
- Abstracting file and table reads through reader factories.
- Abstracting file-system and Delta-table writes through loader factories.
- Applying window and aggregate transformations.
- Joining transformed transaction data with customer data.
- Running two separate workflows and writing their results to DBFS/Volumes and Unity Catalog.

## Architecture

```text
Local datas/*.csv
        |
        | upload to Databricks Volume
        v
/Volumes/apachespark_e2e/landing/datas/
        |
        +--> Transaction CSV --------------------+
        |                                          |
        +--> Customer CSV --> customer Delta table|
                                                   v
                         Reader factory --> Extractor
                                                   |
                                                   v
                                             Transformers
                                                   |
                                   +---------------+---------------+
                                   |                               |
                                   v                               v
                 iPhone followed by AirPods       Customers with only
                                                   iPhone and AirPods
                                                   |
                                                   v
                                             Loader factory
                                                   |
                                   +---------------+---------------+
                                   |                               |
                                   v                               v
                         Parquet/Delta outputs             Partitioned Delta
                         and Unity Catalog tables          and Unity Catalog table
```

The repository includes architecture screenshots in [docs/](docs/) for Unity Catalog, Volumes, table creation, partitioned output, and analysis results.

## Repository Layout

```text
appleAnalysis/
  01_reader_factory.py       CSV, Parquet, ORC, and Delta reader abstractions
  02_loader_factory.py       DBFS/Volume and Delta sink abstractions
  03_delta_table_creation.py Creates/loads the customer persistent Delta table
  05_transform.py            Customer purchasing-pattern transformations
  06_extractor.py            Extracts transactions and customer data
  07_loader.py               Workflow-specific output sinks
  08_apple_analysis.py       Workflow definitions and runner
datas/
  Customer_Updated.csv
  Products_Updated.csv
  Transaction_Updated.csv
docs/
  Architecture and execution screenshots
README.md
```

## Input Data

### Customer_Updated.csv

| Column | Description |
|---|---|
| `customer_id` | Customer identifier |
| `customer_name` | Customer name |
| `join_date` | Customer join date |
| `location` | Customer location |

### Products_Updated.csv

| Column | Description |
|---|---|
| `product_id` | Product identifier |
| `product_name` | Product name |
| `category` | Product category |
| `price` | Product price |

### Transaction_Updated.csv

| Column | Description |
|---|---|
| `transaction_id` | Transaction identifier |
| `customer_id` | Customer identifier |
| `product_name` | Purchased product |
| `transaction_date` | Transaction date |

`Products_Updated.csv` is included in the repository, but it is not read by the current workflows. The current business logic uses `product_name` from `Transaction_Updated.csv`.

## Databricks Prerequisites

- A Databricks workspace with a Spark runtime that supports Delta Lake.
- Unity Catalog enabled.
- Permission to create a catalog and schemas, create tables, and use/manage volumes.
- A cluster configured for Unity Catalog.
- Access to DBFS or a Databricks Volume for output paths.

The project uses these fixed names:

```text
Catalog: apachespark_e2e
Schema:  landing
Volume:  /Volumes/apachespark_e2e/landing/datas
```

You may rename the catalog, schema, and paths, but every notebook containing these names must be updated consistently.

## Databricks Setup

### 1. Import the project

Import or clone this repository into a Databricks workspace, then open the files under `appleAnalysis/`. Ensure the file names remain in the same folder because the `%run "./05_transform"`-style statements use relative notebook paths.

### 2. Create Unity Catalog objects

Create the catalog and schema expected by the scripts:

```sql
CREATE CATALOG IF NOT EXISTS apachespark_e2e;
CREATE SCHEMA IF NOT EXISTS apachespark_e2e.landing;
```

The scripts expect a Volume named `datas` under `apachespark_e2e.landing`. Create it using the Databricks UI or SQL if it does not already exist:

```sql
CREATE VOLUME IF NOT EXISTS apachespark_e2e.landing.datas;
```

Upload `Customer_Updated.csv` and `Transaction_Updated.csv` to:

```text
/Volumes/apachespark_e2e/landing/datas/
```

The complete output directories are created when the loaders run, subject to permissions.

### 3. Create the customer Delta table

Run `03_delta_table_creation.py` as a Databricks notebook. It:

1. Reads `/Volumes/apachespark_e2e/landing/datas/Customer_Updated.csv` as CSV.
2. Infers the schema and uses the first row as headers.
3. Creates or replaces the temporary view `customer_delta_table`.
4. Writes the data to `apachespark_e2e.landing.customer_delta_table_persist` with `overwrite`.

Run this setup at least once before running `08_apple_analysis.py`, because the extractor reads the customer data from that Unity Catalog table.

## Pipeline Components

### Reader Factory: `01_reader_factory.py`

The `DataSource` abstraction has implementations for:

- CSV
- Parquet
- ORC
- Delta (reads a Unity Catalog table name)

`get_data_source(data_type, file_path)` returns the appropriate source. The Delta implementation uses `spark.read.table(...)`.

### Loader Factory: `02_loader_factory.py`

The `DataSink` abstraction supports:

- `dbfs`: writes the DataFrame using Spark's default format (for example, Parquet when no format is specified).
- `dbfs_with_partition`: writes Delta format partitioned by the configured columns.
- `delta`: writes the DataFrame with `saveAsTable(...)`.

`get_sink_source(...)` selects the sink implementation.

### Extractor: `06_extractor.py`

`AirpodsAfterIphoneExtractor.extract()` reads:

- Transactions from `/Volumes/apachespark_e2e/landing/datas/Transaction_Updated.csv` as CSV.
- Customers from `apachespark_e2e.landing.customer_delta_table_persist` as a Delta/Unity Catalog table.

It returns both DataFrames in a dictionary consumed by the transformers.

### Transformers: `05_transform.py`

#### iPhone followed by AirPods

`AirpodsAfterIphoneTransformer`:

1. Partitions transactions by `customer_id`.
2. Orders transactions by `transaction_date`.
3. Uses `lead("product_name")` to determine the next purchased product.
4. Filters customers whose current product is `iPhone` and next product is `AirPods`.
5. Broadcast-joins the result with customer data.
6. Returns `customer_id`, `customer_name`, and `location`.

For consecutive transactions, “after” is determined by the Spark window ordering. Equal dates have no deterministic next-row ordering unless additional transaction ordering fields are added.

#### Only iPhone and AirPods

`OnlyAirpodsAndIphone`:

1. Groups transactions by `customer_id`.
2. Collects unique product names into a set.
3. Keeps customers who have both `iPhone` and `AirPods` and have exactly two unique products.
4. Broadcast-joins the result with customer data.
5. Returns `customer_id`, `customer_name`, and `location`.

## Analytical Workflows

The runner is in `08_apple_analysis.py`.

Set `name` to select a workflow:

```python
name = "firstWorkFlow"
```

Or:

```python
name = "secondWorkFlow"
```

### First workflow

`FirstWorkFlow` extracts data, runs `AirpodsAfterIphoneTransformer`, and writes the result to:

```text
/Volumes/apachespark_e2e/landing/datas/output/AirPodsAfterIphone
```

The loader's `dbfs` sink calls `write.mode("overwrite").save(...)` without explicitly specifying a format, so the result format is Spark's default for that environment (commonly Parquet).

### Second workflow

`SecondWorkFlow` extracts data, runs `OnlyAirpodsAndIphone`, and writes:

- Partitioned Delta data to `/Volumes/apachespark_e2e/landing/datas/output/AirPodsOnlyIphone`, partitioned by `location`.
- A managed Unity Catalog table to `apachespark_e2e.landing.onlyAirPodsAndIphone`.

The runner currently defaults to `secondWorkFlow`.

## Running the End-to-End Pipeline

1. Attach a cluster.
2. Import files while preserving the `appleAnalysis` folder structure.
3. Create the catalog, schema, and Volume.
4. Upload the CSV files.
5. Run `03_delta_table_creation.py`.
6. Open `08_apple_analysis.py`.
7. Confirm the fixed paths and table names.
8. Choose `firstWorkFlow` or `secondWorkFlow`.
9. Run the notebook.

If notebook imports fail, confirm that `08_apple_analysis.py` is using Databricks `%run` notebook references and that `05_transform.py`, `06_extractor.py`, `07_loader.py`, and `01_reader_factory.py` / `02_loader_factory.py` are imported as notebooks in the same workspace folder.

## Project Evidence

The screenshots in [docs/](docs/) document the Databricks resources created and the pipeline outputs observed during execution.

### Unity Catalog architecture

[![Unity Catalog architecture](docs/Catalog-architecture.png)](docs/Catalog-architecture.png)

**Evidence:** The `apachespark_e2e` catalog contains the `landing` schema, the `customer_delta_table_persist`, `customer_updated`, and `onlyairpodsandiphone` tables, and the `datas` Volume. This confirms the Unity Catalog namespace used by the project.

### Source files and output directory in the Volume

[![Volume and uploaded CSV files](docs/Volums_architecture_and_csv_files_upload.png)](docs/Volums_architecture_and_csv_files_upload.png)

**Evidence:** `/Volumes/apachespark_e2e/landing/datas` contains `Customer_Updated.csv`, `Products_Updated.csv`, `Transaction_Updated.csv`, and the `output` directory. This matches the project setup described in the Databricks Setup section.

### Persistent customer Delta table

[![Persistent customer Delta table](docs/customer_delta_table_persist.png)](docs/customer_delta_table_persist.png)

**Evidence:** `customer_delta_table_persist` is available under `apachespark_e2e.landing`. Its sample data displays `customer_id`, `customer_name`, `join_date`, and `location`, including customer 105 (Eva), 106 (Frank), 107 (Grace), and 108 (Henry).

### Workflow output directories

[![Workflow output directories](docs/delta_table_created.png)](docs/delta_table_created.png)

**Evidence:** The Volume output directory contains `AirPodsAfterIphone` and `AirPodsOnlyIphone`, showing that both workflow sink locations were created.

### iPhone-followed-by-AirPods output

[![iPhone followed by AirPods output](docs/AirPodsAfterIphone_delta_table.png)](docs/AirPodsAfterIphone_delta_table.png)

**Evidence:** The `AirPodsAfterIphone` output path contains a Spark-partition/Parquet-style data file and `_delta_log`, indicating a Delta output. The presence of `_delta_log` may be associated with a Delta-formatted write, even though the current `dbfs` loader does not explicitly specify `format("delta")`; verify the written format if this screenshot is used as an implementation guarantee.

### Partitioned only-iPhone-and-AirPods output

[![Partitioned only iPhone and AirPods output](docs/dbfs_with_partition.png)](docs/dbfs_with_partition.png)

**Evidence:** `AirPodsOnlyIphone` contains `_delta_log` and location-partition directories for `location=Colorado` and `location=Utah`. This supports the loader configuration that partitions the Delta output by `location`.

### Only-iPhone-and-AirPods Unity Catalog result

[![Only iPhone and AirPods table](docs/onlyairpodsandiphone.png)](docs/onlyairpodsandiphone.png)

**Evidence:** The `onlyairpodsandiphone` table sample contains customer 107 (Grace, Colorado) and customer 108 (Henry, Utah). These rows demonstrate the output shape of the second workflow: `customer_id`, `customer_name`, and `location`.

### Evidence summary

| Area | Repository evidence | Project result |
|---|---|---|
| Namespace | [Catalog-architecture.png](docs/Catalog-architecture.png) | Catalog, schema, tables, and Volume are present |
| Input | [Volums_architecture_and_csv_files_upload.png](docs/Volums_architecture_and_csv_files_upload.png) | Source CSV files and output directory are in the Volume |
| Customer source | [customer_delta_table_persist.png](docs/customer_delta_table_persist.png) | Customer Delta table has the expected columns and sample records |
| Workflow sinks | [delta_table_created.png](docs/delta_table_created.png) | Both workflow output directories exist |
| First workflow | [AirPodsAfterIphone_delta_table.png](docs/AirPodsAfterIphone_delta_table.png) | iPhone-followed-by-AirPods output path was created |
| Partitioning | [dbfs_with_partition.png](docs/dbfs_with_partition.png) | Second-workflow output is organized by `location` |
| Final table | [onlyairpodsandiphone.png](docs/onlyairpodsandiphone.png) | Unity Catalog table contains the filtered customer sample |

## Key Technologies

- Apache Spark / PySpark
- Databricks notebooks
- Databricks Unity Catalog
- Delta Lake
- Databricks Volumes
- Window functions
- Broadcast joins
- Factory and extractor/loader abstractions

## Known Project Characteristics and Limitations

- Paths and Unity Catalog names are hard-coded and should be parameterized for reuse.
- `03_delta_table_creation.py` reads one customer CSV file; `06_extractor.py` expects the resulting table to exist.
- `%run "./05_transform"` and related statements require these files to be Databricks notebooks, not local standalone Python modules.
- `03_delta_table_creation.py` defines a SQL `%sql` command inside a notebook and uses its temporary view correctly in the Databricks notebook flow.
- CSV schemas are inferred; for production use, explicitly define schemas and robust date parsing.
- Several classes contain placeholder/abstract methods that are not implemented as fully generalized interfaces.
- Error messages in the reader and loader factories do not interpolate `data_type` or `sink_type` because the code uses string literals rather than f-strings.
- Product data is not used by the current pipeline.
- `transaction_date` should be parsed as a proper date/timestamp and a deterministic tie-breaker (such as `transaction_id`) should be added to window ordering for reliable “next transaction” results.
- The first-workflow output format is implicit; an explicit `format("delta")` or `format("parquet")` makes output behavior more predictable.
- The `firstWorkFlow` class comment and some variable names contain minor spelling inconsistencies; behavior is not affected.

## Troubleshooting

### Table or catalog not found

Confirm:

- The Unity Catalog objects exist.
- The attached cluster can access Unity Catalog.
- The cluster principal has `USE CATALOG`, `USE SCHEMA`, and table/volume permissions.
- The exact names match `apachespark_e2e.landing.customer_delta_table_persist`.

### Volume path not found

Confirm that the `datas` Volume exists and that the CSV files are uploaded directly under `/Volumes/apachespark_e2e/landing/datas/`.

### `%run` import errors

Confirm all referenced files are Databricks notebooks in the expected folder and that notebook paths are relative to the importing notebook.

### Empty transformation results

Inspect the data and types:

- Product names are case-sensitive and must match `iPhone` and `AirPods`.
- Transaction dates must define the intended order.
- The AirPods-after-iPhone workflow requires consecutive rows in the customer's ordered transaction sequence to match the filter.
- The only-two-products workflow uses unique product names, and the set must contain exactly `iPhone` and `AirPods`.
