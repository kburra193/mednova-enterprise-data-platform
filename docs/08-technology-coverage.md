# 08. Technology coverage

## Why each technology, and what else could do it

| Technology | What it is | Why here | Alternatives | Label | Phase |
|---|---|---|---|---|---|
| Python | General language | Common in data work | Scala, Java | LOCAL | 1+ |
| FastAPI | Python web API framework | Type-based validation, automatic API docs | Flask, Django REST, Express | LOCAL | 2 |
| PostgreSQL | Relational database | Transactions, strong SQL, free | MySQL, SQL Server | LOCAL | 2 |
| MongoDB | Document database | Varying payer response shapes; NoSQL practice | PostgreSQL `jsonb`, DynamoDB | LOCAL | 2 |
| PySpark | Python API for Apache Spark | Distributed processing that scales out | pandas, Polars, DuckDB, AWS Glue | LOCAL | 3 |
| Parquet | Columnar file format | Compressed, typed, reads only needed columns | ORC, Avro, CSV | LOCAL | 3 |
| Medallion | Bronze/Silver/Gold layering | Clear quality stages and replay | Raw/staging/mart, Data Vault | LOCAL | 3–4 |
| Star schema | Dimensional model | Easy and fast for reporting | Data Vault, wide tables | LOCAL | 4 |
| React | UI library | Widely used, component-based | Angular, Vue, Streamlit | LOCAL | 5 |
| TypeScript | Typed JavaScript | Catches API mismatches early | JavaScript | LOCAL | 5 |
| Structured Streaming | Spark streaming engine | Reuses Spark skills; checkpoints | Flink, Kafka Streams | LOCAL | 6 |
| Snowflake | Cloud data warehouse | Separate storage and compute | Redshift, BigQuery, Databricks SQL | CLOUD | 7 |
| S3 | Object storage | Standard AWS lake storage | ADLS, GCS, MinIO | CLOUD | 8 |
| Lambda | Serverless functions | Event-driven, no servers | Fargate, Glue | CLOUD | 8 |
| Kinesis | Managed stream | Ordered and replayable | Kafka/MSK, SQS | CLOUD | 8 |
| IAM | AWS permissions | Required for least privilege | n/a | CLOUD | 8 |
| CloudWatch | AWS monitoring | Built in | Datadog, Grafana | CLOUD | 8 |
| Terraform | Infrastructure as code | Repeatable and destroyable | CloudFormation, SAM, CDK | CLOUD | 8 |
| GitHub Actions | CI | Runs tests on push | GitLab CI, Jenkins | CLOUD | 1 |
| Hadoop HDFS | Distributed file system | Explains Spark's history | S3 (usual choice today) | OPTIONAL LAB | 9 |
| Databricks | Managed Spark and lakehouse | Widely used lakehouse platform | EMR, Synapse, Fabric | OPTIONAL LAB | 9 |

## <a id="environment"></a>Development environment

Observed on the development machine on 31 December 2026: Windows 11, Python 3.14, Node 26. No Java or Docker was found on the shell path.

| Choice | Reason |
|---|---|
| WSL2 with Ubuntu | Spark and HDFS behave better on Linux (native Windows needs extra Hadoop binaries); common in data engineering |
| Python 3.12 in a virtual environment | Current PySpark documents 3.11 or newer; 3.12 is a safe choice for library support. 3.14 was not confirmed |
| Java 17 | Minimum required by current PySpark |
| Node LTS | More predictable than a non-LTS release |
| No Docker requirement | One less tool to learn at the start; can be added later |
