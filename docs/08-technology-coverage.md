# 08. Technology coverage

## Why each technology, and what else could do it

| Technology | What it is | Why here | Alternatives | Label | Phase |
|---|---|---|---|---|---|
| Python | General language | Common in data work; listed in the role | Scala, Java | LOCAL | 1+ |
| FastAPI | Python web API framework | Type-based validation, automatic API docs | Flask, Django REST, Express | LOCAL | 2 |
| PostgreSQL | Relational database | Transactions, strong SQL, free | MySQL, SQL Server | LOCAL | 2 |
| MongoDB | Document database | Varying payer response shapes; NoSQL practice | PostgreSQL `jsonb`, DynamoDB | LOCAL | 2 |
| PySpark | Python API for Apache Spark | Distributed processing; listed in the role | pandas, Polars, DuckDB, AWS Glue | LOCAL | 3 |
| Parquet | Columnar file format | Compressed, typed, reads only needed columns | ORC, Avro, CSV | LOCAL | 3 |
| Medallion | Bronze/Silver/Gold layering | Clear quality stages and replay | Raw/staging/mart, Data Vault | LOCAL | 3–4 |
| Star schema | Dimensional model | Easy and fast for reporting | Data Vault, wide tables | LOCAL | 4 |
| React | UI library | Widely used, component-based | Angular, Vue, Streamlit | LOCAL | 5 |
| TypeScript | Typed JavaScript | Catches API mismatches early | JavaScript | LOCAL | 5 |
| Structured Streaming | Spark streaming engine | Reuses Spark skills; checkpoints | Flink, Kafka Streams | LOCAL | 6 |
| Snowflake | Cloud data warehouse | Separate storage and compute; listed in the role | Redshift, BigQuery, Databricks SQL | CLOUD | 7 |
| S3 | Object storage | Standard AWS lake storage | ADLS, GCS, MinIO | CLOUD | 8 |
| Lambda | Serverless functions | Event-driven, no servers | Fargate, Glue | CLOUD | 8 |
| Kinesis | Managed stream | Named in the role; replayable | Kafka/MSK, SQS | CLOUD | 8 |
| IAM | AWS permissions | Required for least privilege | n/a | CLOUD | 8 |
| CloudWatch | AWS monitoring | Built in | Datadog, Grafana | CLOUD | 8 |
| Terraform | Infrastructure as code | Repeatable and destroyable | CloudFormation, SAM, CDK | CLOUD | 8 |
| GitHub Actions | CI | Runs tests on push | GitLab CI, Jenkins | CLOUD | 1 |
| Hadoop HDFS | Distributed file system | Listed in the role; explains Spark's history | S3 (usual choice today) | OPTIONAL LAB | 9 |
| Databricks | Managed Spark and lakehouse | Listed in the role | EMR, Synapse, Fabric | OPTIONAL LAB | 9 |

## <a id="environment"></a>Development environment

Observed on the development machine on 31 December 2026: Windows 11, Python 3.14, Node 26. No Java or Docker was found on the shell path.

| Choice | Reason |
|---|---|
| WSL2 with Ubuntu | Spark and HDFS behave better on Linux (native Windows needs extra Hadoop binaries); the role lists Linux |
| Python 3.12 in a virtual environment | Current PySpark documents 3.11 or newer; 3.12 is a safe choice for library support. 3.14 was not confirmed |
| Java 17 | Minimum required by current PySpark |
| Node LTS | More predictable than a non-LTS release |
| No Docker requirement | One less tool to learn at the start; can be added later |

## Role alignment

Based on two AHEAD postings read on 31 December 2026. Neither showed a posting date; postings change, so re-read the one you apply to.

- [Senior Technical Consultant - Data & Analytics (US, remote)](https://jobs.lever.co/thinkahead/8f4bb373-c966-4fca-93de-e36159656334): the primary target of this design.
- [Senior Technical Consultant, Data (India, remote)](https://jobs.lever.co/thinkahead/972a6f45-69e1-4c22-8c8a-de52d153fc34): more Snowflake, Azure and Power BI.

| Requirement (paraphrased) | Posting | Covered by | Strength of evidence |
|---|---|---|---|
| Batch and streaming pipelines, structured and unstructured | US | Phases 3, 6 | Built locally |
| Streaming applications with Kinesis and Lambda | US | Phase 8 | Small cloud demo |
| SQL and NoSQL structures | US | Phases 2, 4 | Built locally |
| ELT for data lake and Snowflake; Hadoop | US | Phases 7, 9 | Cloud demo; optional lab |
| APIs serving data | US | Phase 2 | Built locally |
| Secure and monitor data systems | US | Phases 5, 8 | Partial: demo scale |
| Spark, Databricks, Python | US | Phases 3, 9 | Databricks only if the lab is done |
| Data architecture and modelling | US | Docs, Phase 4 | Design and implementation |
| Scrum delivery and estimation | US | Phase gates as sprints | Light: solo work |
| Client communication | US | Discovery, requirements, demo | Practice only |
| Snowflake streams, tasks, dynamic tables, governance | India | Phase 7 | Partial |
| Medallion and dimensional modelling | India | Phases 3, 4 | Built locally |
| CI/CD and reconciliation | India | Phases 1, 4 | Built locally |
| Azure, ADF | India | **Not covered** | Gap |
| Power BI (DAX, semantic model) | India | **Not covered** | Gap; possible later add-on |

### What a portfolio cannot show

The US posting asks for years of professional experience (8+ overall, 4+ in data architecture and modelling, 4+ with big data platforms, 4+ programming, 2+ cloud). This project adds skills and talking points; it does not add years. Present your real experience alongside it.
