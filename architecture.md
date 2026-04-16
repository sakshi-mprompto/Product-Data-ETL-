```mermaid
flowchart TB

%% HOT PATH
subgraph HOT_PATH [Hot Path - Real Time Ingestion]

A[JS Snippet - Batch events]
B[CloudFront WAF]
C[API Gateway POST events]
D[Ingest Lambda Validate enrich]
E[Firehose PutRecordBatch]
F[S3 Bronze Parquet Glacier]

CFG[DynamoDB client configs]
L1[CloudWatch Logs Lambda]
L2[CloudWatch Metrics]

A --> B --> C --> D --> E --> F
CFG -.-> D
D -.-> L1
D -.-> L2
E -.-> L2

end

%% WARM PATH
subgraph WARM_PATH [Warm Path - Batch Processing]

G[EventBridge 01:00 IST]
H[Glue ETL bronze to silver]
I[S3 Silver Glacier]
J[Glue Crawlers]
K[Athena Queries]
M[S3 CSV Output]
N[Lambda CSV to DynamoDB]
L[DynamoDB dashboard_gold]

L3[CloudWatch Logs Glue]
L4[CloudWatch Logs Lambda]
L5[CloudWatch Metrics]

G --> H
F --> H
H --> I --> J --> K --> M --> N --> L

H -.-> L3
N -.-> L4
H -.-> L5
K -.-> L5

end

%% READ PATH
subgraph READ_PATH [Read Path Serving]

UI[Frontend UI React Vue]
SL[Serving Lambda Function URL]

UI --> SL --> L

end
```
