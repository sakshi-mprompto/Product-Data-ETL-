import sys
import json
import re
import uuid
import boto3
import traceback
import time
import datetime
from botocore.exceptions import ClientError
from typing import Dict, Any, List

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
import pyspark.sql.functions as F
from pyspark.sql.types import StringType, DoubleType
from pyspark.sql import DataFrame
from pyspark.sql.window import Window

# ------------------------- UTILS -------------------------
def log(msg: str):
    """Simple logging function."""
    try:
        log_prefix = f"[{datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}][{globals().get('JOB_RUN_ID', 'DRIVER')}]"
    except:
        log_prefix = f"[{datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}][DRIVER]"
        
    print(f"{log_prefix} {msg}")

def sanitize_colname_raw(c: str) -> str:
    """Sanitizes column names for Spark compatibility."""
    return re.sub(r'_+', '_', re.sub(r'[^A-Za-z0-9_]', '_', str(c).strip())).strip('_') if c else ""

# ------------------------- ARGS & INITIALIZATION -------------------------
args = getResolvedOptions(sys.argv, ['JOB_NAME', 'bucket', 'key', 'client_name'])
JOB_NAME = args['JOB_NAME']
BUCKET = args['bucket']
PRODUCT_CONFIG_KEY = args['key'].rstrip('/')
CLIENT_NAME = args['client_name']
if "=" in CLIENT_NAME:
    CLIENT_NAME = CLIENT_NAME.split("=")[-1]

KEY = re.sub(r'^config/', 'raw/', PRODUCT_CONFIG_KEY)
base_filename = PRODUCT_CONFIG_KEY.split('/')[-1].replace('.json', '.csv')
RAW_DATA_KEY = re.sub(r'/[^/]+$', f'/{base_filename}', KEY)

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(JOB_NAME, args)

JOB_RUN_ID = JOB_NAME + '_' + datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
RAW_S3_PATH = f"s3://{BUCKET}/{RAW_DATA_KEY}"
OUTPUT_BASE = f"s3://{BUCKET}/processeddata/{CLIENT_NAME}/"

log(f"JOB={JOB_NAME} BUCKET={BUCKET} RAW_DATA_KEY={RAW_DATA_KEY} CLIENT={CLIENT_NAME} CONFIG={PRODUCT_CONFIG_KEY}")


# ------------------------- S3 HELPER CLASS -------------------------
class S3Helper:
    def __init__(self, bucket_name: str):
        self.bucket_name = bucket_name

    @staticmethod
    def _get_s3_client():
        """Creates a local, non-pickled S3 client."""
        return boto3.client('s3')

    @staticmethod
    def s3_url_to_prefix(s3_url: str) -> str:
        """Extracts the key/prefix from an s3:// URL."""
        parts = s3_url[5:].split('/', 1)
        return parts[1] if len(parts) > 1 else ""

    def load_json(self, key: str) -> Dict[str, Any]:
        s3_client = self._get_s3_client()
        try:
            return json.loads(s3_client.get_object(Bucket=self.bucket_name, Key=key)['Body'].read().decode('utf-8'))
        except Exception as e:
            raise Exception(f"Config Load Failed for s3://{self.bucket_name}/{key}. Error: {e}")

    def safe_copy_delete(self, src_key: str, dst_key: str, retries: int = 3):
        """Performs S3 rename trick (copy + delete) with retry logic."""
        s3_client = self._get_s3_client()
        copy_source = {'Bucket': self.bucket_name, 'Key': src_key}
        for i in range(retries):
            try:
                s3_client.copy_object(Bucket=self.bucket_name, CopySource=copy_source, Key=dst_key)
                s3_client.delete_object(Bucket=self.bucket_name, Key=src_key)
                return
            except ClientError as e:
                if i == retries - 1:
                    log(f"CRITICAL: S3 Copy/Delete Failed for {dst_key}: {e}")
                    raise
                delay = 2 ** i
                log(f"S3 operation failed (attempt {i+1}). Retrying in {delay}s...")
                time.sleep(delay)

    def write_and_rename_single_part(self, df: DataFrame, s3_folder_path: str, final_filename: str, format: str = "csv"):
        """
        Guarantees single file output using repartition(1) + S3 rename trick.
        """
        try:
            df_single_part = df.repartition(1)
            tmp_prefix = s3_folder_path.rstrip('/') + "/_tmp_" + uuid.uuid4().hex + "/"
            
            # --- FIX: Added quote and escape options for standard CSV format ---
            df_single_part.write.mode("overwrite") \
                .format(format) \
                .option("header", True) \
                .option("quote", "\"") \
                .option("escape", "\"") \
                .csv(tmp_prefix)

            s3_client = self._get_s3_client()
            prefix_key = self.s3_url_to_prefix(tmp_prefix)
            resp = s3_client.list_objects_v2(Bucket=self.bucket_name, Prefix=prefix_key)
            part_files = [obj["Key"] for obj in resp.get("Contents", []) if obj["Key"].startswith(prefix_key + "part-")]
            
            if not part_files:
                log(f"Warning: No part files found for {final_filename}. DataFrame may be empty.")
                return

            src_key = part_files[0]
            final_key_prefix = self.s3_url_to_prefix(s3_folder_path).rstrip('/') + "/"
            dst_key = final_key_prefix + final_filename
            self.safe_copy_delete(src_key, dst_key)

            delete_objects = [{'Key': obj['Key']} for obj in resp.get('Contents', [])]
            if delete_objects:
                s3_client.delete_objects(Bucket=self.bucket_name, Delete={'Objects': delete_objects})
            log(f"Created single file: s3://{self.bucket_name}/{dst_key}")
        except Exception as e:
            log(f"Warning: Failed to write single part CSV {final_filename}: {e}")

    def write_single_csv_and_rename(self, df: DataFrame, s3_folder: str, target_filename: str):
        """Wrapper for Quarantined output, using the robust single-part write."""
        self.write_and_rename_single_part(df, s3_folder, target_filename, format="csv")

# ------------------------- DATA PROCESSOR CLASS -------------------------
class DataProcessor:
    def __init__(self, spark_session: SparkContext, config: Dict[str, Any]):
        self.spark = spark_session
        self.config = config
        self.user_report = {"stats": {"read": 0, "accepted": 0, "rejected": 0, "warnings": 0}, "errors": []}
        self.category_column = config.get("category_column", "product_category")
        self.sanitized_category_col = sanitize_colname_raw(self.category_column)
        self.columns_config = config.get("columns", {})
        self.critical_cols = [
            "handle", "title", "body_html", "vendor", "product_type", "tags",
            "variant_title", "price", "compare_at_price", "seo_description",
            "available", self.sanitized_category_col
        ]

    def process_data(self, raw_s3_path: str) -> DataFrame:
        df = self._read_raw_data(raw_s3_path)
        df = self._sanitize_column_names(df)
        df = self._apply_column_mapping(df)
        df = self._apply_safety_net(df)
        #df = self._apply_forward_fill(df)
        df = self._apply_tag_merge(df)
        df = self._apply_variant_unpivot(df)
        df = self._apply_cleanup(df)
        df = self._apply_categorization(df)
        df = self._apply_variant_consolidation(df)
        df = self._apply_error_codes(df)
        df = self._select_final_columns(df)
        return df

    # ------------------- Individual Steps (Transformations) -------------------
    def _read_raw_data(self, raw_s3_path: str) -> DataFrame:
        try:
            return self.spark.read.option("header", "true").option("multiLine", True).option("quote", "\"").option("escape", "\"").csv(raw_s3_path)
        except Exception as e:
            raise Exception(f"Failed to read raw data: {e}")

    def _sanitize_column_names(self, df: DataFrame) -> DataFrame:
        return df.toDF(*[sanitize_colname_raw(c) or f"col_{i}" for i, c in enumerate(df.columns)])

    def _apply_column_mapping(self, df: DataFrame) -> DataFrame:
        try:
            raw_cols_normalized = {re.sub(r'[^a-z0-9]', '', str(c).lower()): c for c in df.columns}
            for json_key, info in self.columns_config.items():
                if info.get("target") != "variant_title":
                    actual = raw_cols_normalized.get(re.sub(r'[^a-z0-9]', '', str(json_key).lower()))
                    if actual and actual in df.columns and info.get("target") not in df.columns:
                        df = df.withColumnRenamed(actual, info.get("target"))
        except Exception as e:
            log(f"Warning: Column mapping failed: {e}")
        return df

    def _apply_safety_net(self, df: DataFrame) -> DataFrame:
        for c in self.critical_cols:
            if c not in df.columns:
                log(f"Warning: Column '{c}' missing. Creating placeholder.")
                if c in ["price", "compare_at_price"]:
                    df = df.withColumn(c, F.lit(None).cast(DoubleType()))
                else:
                    df = df.withColumn(c, F.lit(None).cast(StringType()))
        return df

   # def _apply_forward_fill(self, df: DataFrame) -> DataFrame:
     #   try:
     #       if "handle" in df.columns:
      #           df = df.withColumn("input_file_name", F.input_file_name())
       #          window_spec = Window.partitionBy("input_file_name").orderBy(F.monotonically_increasing_id()).rowsBetween(Window.unboundedPreceding, 0)
        #         for c in ["handle", "product_type", "vendor", "body_html", "title", "tags"]:
        #             if c in df.columns:
        #                 df = df.withColumn(c, F.last(F.when(F.trim(F.col(c)) != "", F.col(c)), ignorenulls=True).over(window_spec))
        #         df = df.drop("input_file_name")
        #except Exception as e:
        #    log(f"Warning: Forward fill failed: {e}")
       # return df

    def _apply_tag_merge(self, df: DataFrame) -> DataFrame:
        try:
            tag_cols = [c for c in df.columns if c.startswith("tags_")]
            if tag_cols:
                df = df.withColumn("tags", F.concat_ws(", ", *[F.col(c) for c in tag_cols])).drop(*tag_cols)
        except Exception as e:
            log(f"Warning: Tag merge failed: {e}")
        return df

    def _apply_variant_unpivot(self, df: DataFrame) -> DataFrame:
        try:
            variant_indices = {int(re.match(r'variants_(\d+)_', c).group(1)) for c in df.columns if re.match(r'variants_(\d+)_', c)}
            if variant_indices:
                max_idx = max(variant_indices)
                variant_structs = []
                for i in range(max_idx + 1):
                    variant_structs.append(F.struct(
                        F.col(f"variants_{i}_title").alias("variant_title") if f"variants_{i}_title" in df.columns else F.lit(None).alias("variant_title"),
                        F.col(f"variants_{i}_price").alias("price") if f"variants_{i}_price" in df.columns else F.lit(None).alias("price"),
                        F.col(f"variants_{i}_compare_at_price").alias("compare_at_price") if f"variants_{i}_compare_at_price" in df.columns else F.lit(None).alias("compare_at_price"),
                        F.col(f"variants_{i}_sku").alias("sku") if f"variants_{i}_sku" in df.columns else F.lit(None).alias("sku")
                    ))
                df = df.withColumn("v", F.explode(F.array(*variant_structs))) \
                        .withColumn("variant_title", F.col("v.variant_title")) \
                        .withColumn("price", F.col("v.price")) \
                        .withColumn("compare_at_price", F.col("v.compare_at_price")) \
                        .withColumn("sku", F.col("v.sku")) \
                        .drop("v") \
                        .filter(F.col("variant_title").isNotNull() | F.col("price").isNotNull())
        except Exception as e:
            log(f"Warning: Variant unpivot failed: {e}")
        return df

    def _apply_cleanup(self, df: DataFrame) -> DataFrame:
        for c in ["body_html", "seo_description"]:
            if c in df.columns:
                df = df.withColumn(c, F.trim(F.regexp_replace(F.regexp_replace(F.col(c), r'<(br|/tr|/div|/p|/h\d)\s*/?>', " "), r'<[^>]+>', "")))
        for c in ["price", "compare_at_price"]:
            if c in df.columns:
                df = df.withColumn(c, F.regexp_replace(F.col(c), r'[^\d.]', "").cast(DoubleType()))
        return df

    def _apply_categorization(self, df: DataFrame) -> DataFrame:
        df = df.withColumn(self.sanitized_category_col, F.when((F.col(self.sanitized_category_col).isNull()) | (F.trim(F.col(self.sanitized_category_col)) == ""), F.lit("Uncategorized")).otherwise(F.col(self.sanitized_category_col)))
        return df

    def _apply_variant_consolidation(self, df: DataFrame) -> DataFrame:
        try:
            if all(c in df.columns for c in ["handle", "variant_title", "price", "compare_at_price"]):
                df = df.fillna({"price": -1.0, "compare_at_price": -1.0}).withColumn("variant_title", F.coalesce(F.col("variant_title"), F.lit("")))
                group_cols = ["handle", "price", "compare_at_price"]
                meta_cols_to_agg = [c for c in ["title", "body_html", "vendor", self.sanitized_category_col, "tags", "seo_description", "product_type", "available"] if c in df.columns]
                meta_df = df.groupBy("handle").agg(*[F.first(c, ignorenulls=True).alias(f"meta_{c}") for c in meta_cols_to_agg])
                agg_df = df.groupBy(group_cols).agg(F.array_join(F.array_distinct(F.collect_list("variant_title")), ", ").alias("variant_title"))
                df = agg_df.join(meta_df, on="handle", how="left")
                for c in meta_cols_to_agg:
                    if f"meta_{c}" in df.columns: df = df.withColumn(c, F.col(f"meta_{c}")).drop(f"meta_{c}")
                df = df.withColumn("price", F.when(F.col("price") == -1.0, None).otherwise(F.col("price"))).withColumn("compare_at_price", F.when(F.col("compare_at_price") == -1.0, None).otherwise(F.col("compare_at_price")))
        except Exception as e:
            log(f"Warning: Variant consolidation failed: {e}")
        return df

    def _apply_error_codes(self, df: DataFrame) -> DataFrame:
        df = df.withColumn("error_code", F.when((F.col("handle").isNull()) | (F.trim(F.col("handle")) == ""), F.lit("CRITICAL:MISSING_HANDLE")).otherwise(F.lit("OK")))
        return df

    def _select_final_columns(self, df: DataFrame) -> DataFrame:
        final_cols = [c for c in self.critical_cols if c in df.columns]
        return df.select(*final_cols, "error_code")

# ------------------------- OUTPUT WRITER CLASS (SLOW CATEGORY MERGE) -------------------------
class OutputWriter:
    def __init__(self, job_run_id: str, output_base: str, s3_helper: S3Helper, sanitized_category_col: str):
        self.job_run_id = job_run_id
        self.s3_helper = s3_helper
        self.sanitized_category_col = sanitized_category_col
        # Output path for single file per category
        self.category_output_path = output_base + "categories/" 
        self.quarantine_path = output_base + "quarantine/"
        self.athena_parquet_path = output_base + "athena_parquet_data/"
        self.logs_prefix = self.s3_helper.s3_url_to_prefix(output_base) + "logs/"

    def _write_parquet_with_retry(self, df: DataFrame, path: str, partitions: List[str], retries=3):
        """Attempts to write Parquet output with retries on failure."""
        log(f"Writing Parquet to {path}...")
        for i in range(retries):
            try:
                df.write.mode("overwrite").partitionBy(*partitions).format("parquet").option("compression", "snappy").save(path)
                log("Parquet write successful.")
                return
            except Exception as e:
                if i == retries - 1:
                    log(f"CRITICAL: Parquet write failed after {retries} attempts: {e}")
                    raise
                delay = 5 * (2 ** i)
                log(f"Parquet write failed (attempt {i+1}). Retrying in {delay}s...")
                time.sleep(delay)

    def _write_single_category_csv_files(self, accepted_df: DataFrame):
        """
        WRITES ONE CSV FILE PER CATEGORY.
        ⚠️ This step is slow and sequential, forcing repartition(1) for every category.
        """
        log(f"Starting sequential single-file CSV output by category to: {self.category_output_path}...")
        
        # 1. Collect all distinct categories (small job)
        category_values = accepted_df.select(self.sanitized_category_col).distinct().rdd.map(lambda row: row[self.sanitized_category_col]).collect()
        
        if not category_values:
            log("No categories found to process.")
            return

        # 2. Iterate sequentially over each category
        for cat_val in category_values:
            safe_cat = sanitize_colname_raw(cat_val)
            cat_df = accepted_df.filter(F.col(self.sanitized_category_col) == cat_val)
            
            # Create a dedicated sub-folder for the category output
            category_folder = f"{self.category_output_path}{safe_cat}/"
            target_filename = f"{safe_cat}.csv"
            
            # Use the single-file writer (repartition(1) + rename)
            self.s3_helper.write_and_rename_single_part(cat_df, category_folder, target_filename)
        
        log("Sequential category CSV output complete.")


    def write_all_outputs(self, df: DataFrame, user_report: Dict[str, Any]) -> Dict[str, Any]:
        """Uses single-pass aggregation and runs sequential category writes."""
        try:
            df.cache()

            # 1. CRITICAL EFFICIENCY STEP: Compute all counts in one Spark job
            counts_df = df.groupBy("error_code", self.sanitized_category_col).count()
            
            # Extract final counts from the single aggregation pass
            agg_metrics = counts_df.groupBy().agg(
                F.sum("count").alias("total_rows"),
                F.sum(F.when(F.col("error_code").like("CRITICAL:%"), F.col("count")).otherwise(0)).alias("rejected_count"),
                F.sum(F.when(F.col(self.sanitized_category_col) == "Uncategorized", F.col("count")).otherwise(0)).alias("un_count")
            ).collect()[0]

            total_rows = agg_metrics["total_rows"]
            rejected_count = agg_metrics["rejected_count"]
            un_count = agg_metrics["un_count"]
            
            # Update report stats
            accepted_count = total_rows - rejected_count
            user_report["stats"]["read"] = total_rows
            user_report["stats"]["accepted"] = accepted_count
            user_report["stats"]["rejected"] = rejected_count

            # Split DataFrames for writing
            accepted_df = df.filter(F.col("error_code") == "OK").drop("error_code")
            rejected_df = df.filter(F.col("error_code").like("CRITICAL:%"))
            uncategorized_df = df.filter(F.col(self.sanitized_category_col) == "Uncategorized")
            
            # --- OUTPUT STEPS ---

            # 2. Write Parquet for Athena (partitioned by category)
            self._write_parquet_with_retry(accepted_df, self.athena_parquet_path, partitions=[self.sanitized_category_col])
            
            # 3. SEQUENTIAL CATEGORY CSV OUTPUT (NEW REQUIREMENT)
            self._write_single_category_csv_files(accepted_df)
            
            # 4. Write rejected rows (quarantine) - Consolidated to single file
            if rejected_count > 0:
                log("Writing rejected rows to quarantine (single file)...")
                self.s3_helper.write_single_csv_and_rename(
                    rejected_df,
                    self.quarantine_path, 
                    f"{self.job_run_id}_rejected.csv"
                )
                for row in rejected_df.groupBy("error_code").count().collect():
                    user_report["errors"].append(f"Rejected {row['count']} rows due to {row['error_code']}")

            # 5. Write Uncategorized rows (quarantine) - Consolidated to single file
            if un_count > 0:
                log("Writing Uncategorized rows to quarantine (single file)...")
                self.s3_helper.write_single_csv_and_rename(
                    uncategorized_df,
                    self.quarantine_path, 
                    "Uncategorized.csv"
                )
                user_report["stats"]["warnings"] = un_count
                user_report["errors"].append(f"Warning: {un_count} Uncategorized rows found.")

            # 6. Write Logs
            self._write_logs(total_rows, accepted_count, rejected_count, user_report)
            
            # 7. Clean up cache
            df.unpersist()

            return user_report

        except Exception as e:
            log(f"CRITICAL: Output writing failed: {e}")
            raise

    def _write_logs(self, total_rows: int, accepted_count: int, rejected_count: int, user_report: Dict[str, Any]):
        s3_client = self.s3_helper._get_s3_client()
        log("Writing Logs...")
        summary = {
            "job_run_id": self.job_run_id,
            "total_input": total_rows,
            "total_output": accepted_count,
            "total_rejected": rejected_count
        }
        s3_client.put_object(Bucket=self.s3_helper.bucket_name, Key=self.logs_prefix + "summary.json",
                             Body=json.dumps(summary, indent=2))

        final_payload = {
            "status": rejected_count == 0,
            "message": "Success" if rejected_count == 0 else "Failed with rejections",
            "details": user_report
        }
        s3_client.put_object(Bucket=self.s3_helper.bucket_name, Key=self.logs_prefix + "error.json",
                             Body=json.dumps(final_payload, indent=2))

# ------------------------- JOB RUNNER (ORCHESTRATION) -------------------------
def run_etl():
    """Main function to run the ETL job."""
    
    try:
        s3_helper = S3Helper(BUCKET)
        
        # 1. Load Configuration
        productconfig = s3_helper.load_json(PRODUCT_CONFIG_KEY) 
        
        # 2. Process Data
        processor = DataProcessor(spark, productconfig)
        processed_df = processor.process_data(RAW_S3_PATH)
        
        # 3. Write Output
        writer = OutputWriter(JOB_RUN_ID, OUTPUT_BASE, s3_helper, processor.sanitized_category_col)
        writer.write_all_outputs(processed_df, processor.user_report)
        
        log("Job Complete.")

    except Exception as e:
        log(f"CRITICAL JOB FAILURE: {e}")
        traceback.print_exc()
        raise

    finally:
        job.commit()

# Execute the job
run_etl()
