
# AWS Glue Product Data ETL Pipeline

## Overview
This repository hosts a production-ready **AWS Glue (PySpark)** job designed to normalize, transform, and categorize raw e-commerce product data.

The pipeline solves a common data engineering challenge: converting **"Wide-Format"** CSV exports (where product variants are spread across columns) into a **"Long-Format"** relational structure suitable for SQL analytics (Amazon Athena) and downstream integration.

It features a robust **Dynamic Configuration System** that allows non-engineers to map columns and define categorization rules via a simple JSON file, without modifying the source code.

## Architecture & Data Flow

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
