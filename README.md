
# AWS Glue Product Data ETL Pipeline

## 📖 Overview
This repository hosts a production-ready **AWS Glue (PySpark)** job designed to normalize, transform, and categorize raw e-commerce product data.

The pipeline solves a common data engineering challenge: converting **"Wide-Format"** CSV exports (where product variants are spread across columns) into a **"Long-Format"** relational structure suitable for SQL analytics (Amazon Athena) and downstream integration.

It features a robust **Dynamic Configuration System** that allows non-engineers to map columns and define categorization rules via a simple JSON file, without modifying the source code.

## 🏗️ Architecture & Data Flow

The job follows a strict generic ETL pattern:
1.  **Ingest:** Reads raw, multi-line CSV data from S3.
2.  **Normalize:** Sanitizes headers and maps columns based on an external JSON schema.
3.  **Transform:**
    * **Unpivots** variant columns (e.g., `variants_0_price`, `variants_1_price`) into individual rows.
    * **Consolidates** duplicate parent rows while preserving variant uniqueness.
    * **Cleans** HTML content and enforces type safety on numerical fields.
4.  **Validate:** Segregates invalid rows (missing handles) into a "Quarantine" area.
5.  **Publish:**
    * **Analytics Layer:** Partitioned Parquet files for high-performance querying.
    * **Client Layer:** Single, merged CSV files per category (guaranteed 1 file per folder).

```mermaid
flowchart TD
    subgraph S3_Input ["S3 Input Bucket"]
        RAW[Raw CSV Data]
        CONFIG[JSON Config File]
    end

    subgraph Glue_Job ["AWS Glue (PySpark)"]
        READ[Read & Sanitize Headers]
        MAP[Apply JSON Column Mapping]
        UNPIVOT[Unpivot 'Wide' Variants to Rows]
        CLEAN[HTML Cleaning & Type Casting]
        VALIDATE{Validation Check}
        
        VALIDATE -->|Fail| REJECT[Quarantine DataFrame]
        VALIDATE -->|Pass| ACCEPT[Accepted DataFrame]
    end

    subgraph S3_Output ["S3 Output Bucket"]
        ATHENA[(Athena/Parquet Data)]
        CSV_CAT[Category-Specific CSVs]
        QUARANTINE[Quarantine/Error Logs]
    end

    RAW --> READ
    CONFIG --> MAP
    READ --> MAP --> UNPIVOT --> CLEAN --> VALIDATE
    ACCEPT --> ATHENA
    ACCEPT --> CSV_CAT
    REJECT --> QUARANTINE

```

## ⚙️ Technical Highlights

### 1. The "Wide-to-Long" Unpivot Strategy

The raw data arrives in a "Wide" format where a single row represents a product, and its variants are flattened into columns (e.g., `variants_0_sku`, `variants_1_sku`).

* **The Problem:** SQL databases cannot easily query flattened arrays.
* **The Solution:** The `_apply_variant_unpivot` method detects these patterns using Regex, creates a structured array of objects, and `explodes` them. This turns 1 row with 5 variants into 5 distinct rows, preserving the parent metadata for each.

### 2. The "S3 Rename Trick" for Single File Output

Spark by default writes multiple `part-xxxxx` files per folder. Downstream clients often require exactly **one** CSV file per category.

* **The Implementation:** The `S3Helper.write_and_rename_single_part` method:
1. Repartitions the data to 1 (`.repartition(1)`).
2. Writes to a temporary UUID-tagged folder.
3. Identifies the generated `part-` file.
4. Uses `boto3` to **copy & rename** that file to the final destination (e.g., `Shirts.csv`).
5. Cleans up the temporary folder.



### 3. Dynamic Column Mapping

Hardcoding column names makes ETL brittle. This job uses a `product_config.json` to lookup targets.

* **Logic:** It normalizes the raw header (removes special chars, lowercases) and compares it against the normalized keys in the JSON config. This makes the job resilient to slight variations in input headers (e.g., "Product Name" vs "product_name").

---

## 🚀 Deployment & Usage

### Prerequisites

* **IAM Role:** Glue Service Role with `s3:ListBucket`, `s3:GetObject`, `s3:PutObject`, and `s3:DeleteObject`.
* **S3 Bucket structure:**
* `/config/` (Place your JSON config here)
* `/raw/` (Place your input CSVs here)



### Job Arguments

Configure these parameters in the AWS Glue Job Details tab:

| Parameter | Description | Example Value |
| --- | --- | --- |
| `--bucket` | Target S3 Bucket Name | `my-datalake-bucket` |
| `--key` | Path to the config file (triggers the job logic) | `config/client_xyz/mapping.json` |
| `--client_name` | Identifier for output folder generation | `ClientXYZ` |

### JSON Configuration Format

The `product_config.json` dictates how the job reads the file.

```json
{
  "category_column": "Product Category", 
  "columns": {
    "Source CSV Header": { "target": "internal_spark_column_name" },
    "Title": { "target": "title" },
    "Vendor": { "target": "vendor" },
    "Cost Price": { "target": "price" }
  }
}

```

---

## 📂 Output Directory Structure

The job creates a highly organized folder structure in S3 under `s3://{bucket}/processeddata/{client_name}/`:

### 1. `athena_parquet_data/`

* **Format:** Snappy-compressed Parquet.
* **Structure:** Partitioned by category (`category=Shirts/part-00.parquet`).
* **Use Case:** Point AWS Glue Crawler here to create a queryable SQL table in Athena.

### 2. `categories/`

* **Format:** Standard CSV (Comma separated, double-quoted).
* **Structure:** `/{CategoryName}/{CategoryName}.csv`
* **Feature:** Guaranteed single file per folder.
* **Use Case:** Direct download for clients or integration with legacy systems.

### 3. `quarantine/`

* **Content:**
* `{job_run_id}_rejected.csv`: Rows missing a `handle` (critical key).
* `Uncategorized.csv`: Valid products that had no Category assigned.


* **Use Case:** Debugging data quality issues.

### 4. `logs/`

* **Content:** `summary.json` and `error.json`.
* **Use Case:** Programmatic status checks (e.g., an Airflow DAG can read `error.json` to determine success/failure).

---

## 🛠️ Code Structure

| Class | Responsibility |
| --- | --- |
| **`S3Helper`** | Handles low-level S3 operations (Boto3) including the "Rename Trick" and loading JSON configs. |
| **`DataProcessor`** | The core Spark logic. Contains methods for each transformation step (`_sanitize`, `_unpivot`, `_clean`, etc.). |
| **`OutputWriter`** | Orchestrates the writing process. Manages the logic for separating "Accepted" vs "Rejected" data and triggering the single-file writes. |
| **`run_etl`** | The entry point (main) function that ties everything together. |

## 🐛 Troubleshooting

* **Error:** `CRITICAL:MISSING_HANDLE` in logs.
* **Cause:** The input CSV has rows where the column mapped to `handle` is empty. Check your Mapping JSON to ensure you are pointing to the correct ID column.


* **Error:** `Path does not exist` during read.
* **Cause:** The script infers the CSV path from the Config path. It expects the CSV to be in `raw/` and the config in `config/` with matching filenames.


* **Warning:** `Forward fill failed`
* **Note:** The forward fill logic is currently commented out (`#`). This is intentional for "Wide" format data. If processing "Waterfall" data, uncomment `_apply_forward_fill` in `DataProcessor`.



```

```
