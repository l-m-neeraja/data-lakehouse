# E-Commerce Data Lakehouse with Delta Lake

This project builds an e-commerce data lakehouse pipeline using Apache Spark, Delta Lake, and MinIO. It leverages ACID transactions, schema enforcement, data constraints, upsert MERGE, time travel, and unified batch/streaming operations.

## Architecture
- **MinIO**: S3-compatible storage engine representing the Lake layer.
- **Spark Cluster**: PySpark execution engine running a Master/Worker topology.
- **App Service**: Executable Python script orchestrating the Delta Lake operations (schema enforcement, `MERGE`, `ZORDER`, `VACUUM`).

## Quickstart
1. Clone the repository and configure the environment:
```bash
cp .env.example .env
```
2. Deploy the data infrastructure:
```bash
docker-compose up --build
```
3. The `app` service will execute the main ETL script, completing the following stages:
   - Initializing the `data` bucket.
   - Batch ingestion and partitioning of `products`.
   - Applying `price > 0` data quality constraints.
   - Upserting (`MERGE`) new updates to `customers`.
   - Querying historical `VERSION AS OF 0` (`customers`).
   - Compacting tables with `OPTIMIZE ... ZORDER`.
   - Pruning dead files via `VACUUM`.
   - Processing simulated streaming `sales`.

Once completed, the pipeline outputs `ETL Job Finished Successfully.` and cleanly exits.
