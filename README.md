
# KoboPay Lakehouse | Team Committed
TeamCommitted's LDUG HackDecember 2026 entry: a reliable, cost-aware medallion lakehouse for KoboPay on Databricks Paid Edition, built with Auto Loader, Lakeflow pipelines, Unity Catalog, and Lakeflow Jobs.

**Building a reliable, governed, and cost-aware lakehouse for KoboPay's festive-season transaction analytics.**

An end-to-end Medallion Lakehouse implementation built with Microsoft Azure, Azure Databricks, Delta Lake, Auto Loader, Lakeflow Declarative Pipelines, and Unity Catalog.

**Team:** Team Committed  
**Project:** KoboPay Data Engineering Hackathon  
**Repository:** [TeamCommitted_KoboPay_lakehouse](https://github.com/KateChukwusom/TeamCommitted_KoboPay_lakehouse)

---

## Table of Contents

1. [Project Background](#1-project-background)
2. [Project Objectives](#2-project-objectives)
3. [Technology Stack](#3-technology-stack)
4. [Solution Architecture](#4-solution-architecture)
5. [Cloud Infrastructure and Security](#5-cloud-infrastructure-and-security)
6. [Unity Catalog Organization](#6-unity-catalog-organization)
7. [Data Ingestion – Bronze Layer](#7-data-ingestion--bronze-layer)
8. [Data Transformation – Silver Layer](#8-data-transformation--silver-layer)
9. [Gold Layer and Business Analytics](#9-gold-layer-and-business-analytics)
10. [Pipeline Reliability and Data Quality](#10-pipeline-reliability-and-data-quality)
11. [Pipeline Orchestration](#11-pipeline-orchestration)
12. [Setup and Execution](#12-setup-and-execution)
13. [Results and Business Insights](#13-results-and-business-insights)
14. [Cost Notes](#14-cost-notes)
15. [Repository Structure](#15-repository-structure)
16. [Team Workflow and Collaboration](#16-team-workflow-and-collaboration)
17. [Implementation Status](#17-implementation-status)
18. [Team Members](#18-team-members)

---

## 1. Project Background

KoboPay is a fictional Lagos-based mobile money platform serving customers across Nigeria. Its services include money transfers, market payments, airtime purchases, and bill payments.

During the December festive season, transaction volumes increase as customers send money across the country.

However, the increased activity has exposed several operational challenges:

- Customers report failed transactions despite being debited.
- Some customers appear to have been charged multiple times.
- Payment failures vary across banking partners.
- Transaction records contain duplicates, missing values, inconsistent bank names, and invalid dates.
- The finance team lacks confidence in the accuracy of reported transaction figures.

With an emergency board meeting scheduled for 19 December, the executive team needs reliable answers to these operational and financial questions.

**Our mission is to build a trustworthy data platform that transforms inconsistent operational exports into validated, business-ready datasets while maintaining cost efficiency.**

## 2. Project Objectives

The project follows three major phases:

### Architecture

- Design a Medallion Lakehouse using Bronze, Silver, and Gold layers.
- Organize datasets using Unity Catalog.
- Establish governed access to Azure Data Lake Storage Gen2.
- Document the architecture and key engineering decisions.

### Engineering

- Incrementally ingest weekly transaction files.
- Implement Lakeflow Declarative Pipelines.
- Clean, standardize, and deduplicate operational records.
- Implement data quality expectations.
- Orchestrate pipeline execution using Lakeflow Jobs.
- Validate pipeline outputs using tests and SQL queries.

### Analytics

Build analytical datasets and reporting outputs that answer the board's questions:

1. How bad are failed payments, and which banks contribute most to the failures?
2. Where is money flowing during the festive season?
3. When is the transaction system under the most pressure?
4. Are there accounts exhibiting suspicious transaction behaviour?

Additional analysis will investigate duplicate charges and failed transactions that resulted in wallet debits.

---

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Microsoft Azure | Cloud infrastructure |
| Azure Data Lake Storage Gen2 | Source file storage |
| Azure Databricks | Data engineering and processing |
| Unity Catalog | Data governance and access management |
| Delta Lake | Lakehouse storage format |
| Auto Loader | Incremental file ingestion |
| Lakeflow Declarative Pipelines | Declarative data transformations |
| Lakeflow Jobs | Pipeline orchestration and scheduling |
| Python | Transformation and pipeline logic |
| Spark SQL | Data exploration, validation, and analytics |
| GitHub | Version control and team collaboration |

---

## 4. Solution Architecture

The platform follows the Medallion architecture, separating raw ingestion, data refinement, and business-level analytical processing.

### 4.1 Architecture Diagram

The architecture diagram will be maintained in the `images/` directory.

![KoboPay Lakehouse Architecture](images/architecture.jpeg)

**Architecture diagram:** `images/architecture.png`

The diagram illustrates:

- Azure Data Lake Storage Gen2 and the landing container.
- Databricks Access Connector and Unity Catalog external location.
- Unity Catalog volume used to access source files.
- Auto Loader and incremental ingestion.
- Bronze, Silver, and Gold data layers.
- Lakeflow Declarative Pipelines.
- Lakeflow Jobs and orchestration dependencies.
- Data quality checks and validation.
- Gold analytical outputs and dashboards.

### 4.2 Architecture Design Rationale

**Medallion architecture**

The Bronze, Silver, and Gold layers separate ingestion responsibilities from data quality enforcement and business analytics.

- Bronze preserves the initial ingested representation of source data.
- Silver provides standardized, cleaned, deduplicated, and validated datasets.
- Gold exposes business-oriented datasets optimized for analytical consumption.

This separation makes the platform easier to maintain, troubleshoot, and extend.

**Unity Catalog**

Unity Catalog provides a centralized governance structure for managing data assets, schemas, tables, volumes, and access permissions.

**Lakeflow Declarative Pipelines**

Lakeflow Declarative Pipelines manage the dependencies and transformations between the Medallion layers.

**Lakeflow Jobs**

Lakeflow Jobs provide the orchestration layer responsible for scheduling and coordinating pipeline execution, retries, and failure notifications.

The distinction is important: the pipeline defines how data is transformed, while the Job controls when and how the pipeline is executed.

---

## 5. Cloud Infrastructure and Security

The platform is provisioned on Microsoft Azure under the `big_osas` subscription.

### 5.1 Azure Storage Infrastructure

**Storage Account:** `thecommittedstorage`

The storage account has Hierarchical Namespace enabled, providing Azure Data Lake Storage Gen2 capabilities.

Two containers organize the storage environment:

| Container | Responsibility |
|---|---|
| `landing` | Holds incoming operational source files. |
| `delta` | Provides storage for Delta Lake data organized by Medallion layer. |

The landing container contains the following source directories:

```text
landing/
├── banks/
├── failed_payment_reasons/
├── transaction/
├── users/
└── wallets/
```

**Storage account and containers**

![Azure Storage Containers](images/containers_created_in_storage_account.jpeg)

**ADLS Gen2 directory organization**

![Azure Data Lake Directory Structure](images/folders_in_Azure_data_lake.jpeg)

**Delta container organization**

![Delta Container Structure](images/folders_in_delta_container.jpeg)

### 5.2 Unity Catalog External Location

An external location named `ldug_minihackathon_location` connects Azure Databricks to the ADLS Gen2 storage environment.

The connection uses the Azure Databricks Access Connector:

```text
azuredatabricksaccessconnector
```

The configured permissions support:

- Read
- List
- Write
- Delete
- File Events Read

Associated Azure roles include:

- Storage Blob Data Contributor
- Storage Queue Data Contributor
- EventGrid Data Contributor

![Databricks External Location Configuration](images/external_location_setup_on_databricks.jpeg)

### 5.3 Identity and Access Management

Access to Azure resources and Databricks is managed through Azure Entra ID and Databricks workspace permissions.

The team uses an Entra ID group named `The Committed` to manage shared access.

The group has the Storage Blob Data Contributor role on the `thecommittedstorage` account.

![Azure Entra ID Team Group](images/Guestusers_on_microsoftentraID.jpeg)

**Access Connector permissions**

![Access Connector Permissions](images/permissions_to_access_connector.jpeg)

**Entra ID permissions**

![Entra ID Permissions](images/permissions_on_microsoftentraID.jpeg)

**Databricks workspace permissions**

Workspace access is configured to support the team's development and data consumption requirements, including Consumer access, Databricks SQL access, and Workspace access.

![Databricks Workspace Permissions](images/permissions_databricks_workspace.jpeg)

### 5.4 Source Control Security

The project is maintained in GitHub:

[TeamCommitted_KoboPay_lakehouse](https://github.com/KateChukwusom/TeamCommitted_KoboPay_lakehouse)

The `main` branch is protected through the `Protect-mainbranch` ruleset.

The ruleset supports controlled integration through feature branches and pull-request reviews.

![GitHub Branch Protection](images/ruleset_created_to_protect_main_branch.jpeg)

---

## 6. Unity Catalog Organization

The project uses a dedicated Unity Catalog catalog:

```text
kobopay
```

The catalog provides a logical separation between the different stages of data processing.

### 6.1 Catalog Structure

```text
Unity Catalog
│
└── kobopay
    │
    ├── bronze
    │   ├── banks
    │   ├── failed_payment_reasons
    │   ├── transaction
    │   ├── users
    │   ├── wallets
    │   │
    │   └── Volumes
    │       └── landing_vol
    │
    ├── silver
    │   ├── banks
    │   ├── failed_payment_reasons
    │   ├── transaction
    │   ├── users
    │   ├── wallets
    │
    └── gold
    │   ├── dim_date
    │   ├── fct_transactions
    │   ├── fct_wallets
    │   ├── dim_users
    |   ├── dim_banks
    │   ├── dim_failure_reasons
    |    ├── agg_bank_daily
    │   ├── agg_corridor_daily
    │   ├── user_risk
    │   ├── vw_bank_failure_monthy
    |   ├── vw_corridor_monthly
    │   ├── vw_double_charges
    |   ├── vw_peak_hours
    │   ├── vw_suspicious_accounts
    
    
```

The Bronze schema and its five tables are visible in the current Unity Catalog implementation.

The Silver schema also maintained all five cleaned and standardized tables while Gold schemas represent the logical modeling of Business rules.

### 6.2 Unity Catalog Volume

The landing volume provides governed access to source files stored in ADLS Gen2.

```text
/Volumes/kobopay/bronze/landing_vol/
```

The volume is used as the source location for Auto Loader ingestion.

![Unity Catalog Bronze Schema and Volume](images/ingestion_to_UCvolumes_from_ADLS.jpeg)

---

## 7. Data Ingestion – Bronze Layer

**Status: Completed**

The Bronze layer ingests raw operational datasets from ADLS Gen2 into Databricks.

The ingestion process uses Auto Loader within Lakeflow Declarative Pipelines to discover and incrementally process incoming files.

Source files are accessed through the Unity Catalog volume:

```text
/Volumes/kobopay/bronze/landing_vol/
```

### 7.1 Bronze Source Tables

Five source datasets are ingested into `kobopay.bronze`.

| Target table | Source directory | Description |
|---|---|---|
| `banks` | `landing_vol/banks/` | Nigerian bank reference records and bank codes. |
| `failed_payment_reasons` | `landing_vol/failed_payment_reasons/` | Failure reason codes (F01–F07), categories, and retry indicators. |
| `transaction` | `landing_vol/transaction/` | Payment, transfer, airtime, bill payment, and cash-out events. |
| `users` | `landing_vol/users/` | Customer profiles, locations, KYC tiers, and account statuses. |
| `wallets` | `landing_vol/wallets/` | Personal and merchant wallet accounts, balances, and daily limits. |

### 7.2 Ingestion Design

The Bronze ingestion process follows these principles:

- **Incremental ingestion:** Newly discovered files are processed without requiring a complete reload.
- **Source preservation:** Raw source records are retained in the Bronze layer for downstream processing.
- **Checkpoint management:** Auto Loader checkpoints maintain ingestion progress.
- **Governance:** Bronze datasets are registered under Unity Catalog.
- **Separation of concerns:** Raw ingestion remains independent of downstream cleaning and business transformations.

### 7.3 Ingestion Validation

The ingestion process is considered complete based on the availability of the five Bronze source tables.

Additional validation evidence, including source-to-target row counts, file discovery behaviour, and repeated-run checks, will be documented as part of the reliability testing.

---

## 8. Data Transformation – Silver Layer


The Silver layer transforms raw Bronze datasets into standardized, consistent, and analytically reliable records.

Transformation logic is implemented using Python and Lakeflow Declarative Pipelines.

### 8.1 Transformation Responsibilities

The current transformation work covers:

- Data type standardization.
- Duplicate record handling.
- Nigerian state name standardization.
- Missing and invalid value handling.
- Business-rule validation.
- Data quality expectations using `@dp.expect`.
- 

### 8.2 Data Type Standardization

Examples of standardized data types include:

| Data category | Target data type |
|---|---|
| Transaction and event dates | `DATE` |
| Monetary values | `DECIMAL(18,2)` |
| Integer-valued fields | `INT` |


### 8.3 Data Quality Expectations

Lakeflow Declarative Pipelines expectations are used to define data quality conditions within the Silver transformation layer.

Each expectation specifies a condition that records must satisfy. The handling of records that violate these conditions is defined by the project's data quality policy.

**The handling strategy for each expectation, including whether invalid records are retained, dropped, or cause pipeline failure, is documented in** [Section 10: Pipeline Reliability and Data Quality](#10-pipeline-reliability-and-data-quality).
---

## 9. Gold Layer and Business Analytics

The Gold layer contains business-oriented datasets designed to answer KoboPay's operational and financial questions.

The analytical outputs are built on validated Silver datasets.

### 9.1 Board Question 1: Failure Rate by Bank

**Business question:** How bad are failed payments, and which banks are contributing most to transaction failures?

 Analysis:

- Failed transaction rate by bank.
- Transaction failure distribution.
- Comparison of failure rates during December against the available baseline period.
- Failure reasons and their distribution across banking partners.

### 9.2 Board Question 2: Top Transfer Corridors

**Business question:** Where is money flowing during the festive season?

Analysis:

- Transaction volume by sender state and receiving state.
- Highest-volume transfer corridors.
- Changes in transfer patterns during December.
- Geographic distribution of transaction activity.

### 9.3 Board Question 3: Peak Transaction Hours

**Business question:** When is the transaction system under the most pressure?

Analysis:

- Transaction volume by hour.
- Identification of peak transaction periods.
- Comparison of activity across festive-season dates.

All time-based analysis will use Lagos local time (Africa/Lagos), ensuring that reported peak hours reflect Nigerian operating hours.

### 9.4 Board Question 4: Suspicious Accounts

**Business question:** Are there accounts exhibiting potentially abusive transaction behaviour?

Analysis:

- Accounts with unusually high failed transaction attempts.
- Unusually large transfers.
- Transactions occurring at unusual hours.
- Combinations of suspicious transaction patterns.

The analytical rules and thresholds used to identify suspicious accounts will be explicitly documented.

### 9.5 Bonus Analysis

**Double charges**

Identify customers who were charged more than once for the same underlying transaction, using transaction-level timestamps and appropriate matching criteria.

Report:

- Number of affected customers.
- Number of duplicate charges.
- Total duplicate amount in Naira.

**Failed but debited transactions**

Identify failed transactions associated with actual wallet debits.

Report:

- Number of affected transactions.
- Number of affected customers.
- Total amount debited in Naira despite transaction failure.

### 9.6 Analytical Outputs

The final Gold layer supports SQL-based analysis and/or Databricks dashboards.

Screenshots, SQL queries, and verified business findings will be included here after implementation.

---

## 10. Pipeline Reliability and Data Quality

Reliability is a core design requirement because incorrect financial records can lead to misleading business conclusions.

The platform addresses the following engineering concerns.

### 10.1 Incremental and Idempotent Processing

Auto Loader is used to discover and process new files incrementally.

The pipeline design aims to ensure that repeated executions do not introduce duplicate records or unnecessarily reload previously processed data.

Idempotency will be validated through repeated-run tests and output comparisons.

### 10.2 Deduplication

Duplicate handling will cover two distinct scenarios:

1. **Exact duplicates:** Repeated copies of the same source record.
2. **Business-level duplicates:** Separate records that represent the same underlying financial transaction, including potential double-charge scenarios.

These cases require different matching strategies and will be documented separately.

### 10.3 Data Quality and Invalid Record Handling

Lakeflow Declarative Pipelines expectations are used to enforce data quality conditions across the source datasets.

For identifier validation, the project adopts different handling policies based on the dataset:

| Dataset | Data Quality Policy | Reason |
|---|---|---|
| Users | Fail the pipeline | Invalid user identifiers can compromise downstream relationships and customer-level analysis. |
| Transactions | Fail the pipeline | Invalid transaction identifiers affect transaction integrity, deduplication, and financial reconciliation. |
| Banks | Retain records with warnings | Invalid bank identifiers are flagged for investigation without immediately stopping ingestion. |
| Failed Payment Reasons | Retain records with warnings | Invalid identifiers are flagged while preserving source records for investigation. |
| Wallets | Retain records with warnings | Invalid wallet identifiers affect transaction integrity, deduplication, and financial reconciliation.|

This policy distinguishes between datasets where identifier integrity is critical to downstream processing and datasets where retaining records for further investigation is preferred.

### 10.4 Schema Handling

The ingestion and transformation processes must account for differences in source file formats and unexpected schema changes.

The final implementation documents:

## Schema Management & Ingestion Governance

To handle source file ingestion and schema changes reliably across the Bronze and Silver layers, we implemented the following controls in `bronze.py` and our Silver transformation modules:

* **Supported Source Formats:** Configured Databricks **Auto Loader (`cloudFiles`)** with `.option("cloudFiles.format", "parquet")` to incrementally ingest Parquet files from Unity Catalog Volumes (`/Volumes/kobopay/bronze/landing_vol/`).
  
* **Schema Inference & Explicit Schema Definitions:**
  * **Bronze Layer:** Leveraged Auto Loader's built-in schema inference on Parquet metadata, enriching every record with lineage columns (`_source_file` via `_metadata.file_path` and `_ingested_at` via `current_timestamp()`).
    
  * **Silver Layer:** Enforced explicit schema contracts using strict type conversions (`DATE`, `INT`, `DECIMAL(18,2)`) and explicit `.select(...)` projections across `silver_users`, `silver_wallets`, and `silver_transactions`.
    
* **Handling of Unexpected Columns:** Relied on Lakeflow Declarative Pipelines' default Auto Loader schema evolution (`addNewColumns`), which automatically detects new source columns, updates the inferred schema, and appends them to Bronze tables—while explicit `.select(...)` projections in Silver shield downstream models from unapproved columns.
  
* **Handling of Missing or Incompatible Fields:**
  * **Missing Fields:** Columns omitted from incoming Parquet batches are ingested as `NULL` in Bronze and validated in Silver using `@dp.expect` and `@dp.expect_or_fail` rules
    
  * **Incompatible Fields:** Configured Auto Loader's `rescuedDataColumn` (`_autoloader_rescued`) during stream read to prevent type-mismatch crashes, while keeping Bronze schemas lean by dropping transient rescued columns prior to Silver type-casting and expectation checks. *(Note: Retaining `_autoloader_rescued` in Bronze is recommended for future production auditing of type-mismatched payloads).*
    
* **Recovery Procedures for Source Schema Changes:**
  * **Additive Schema Changes:** Auto Loader automatically records the updated schema in its managed pipeline checkpoint and resumes incremental ingestion on the next run without manual intervention.
    
  * **Breaking Schema Changes:** When incompatible column types or structural changes occur, recovery is executed by updating the explicit type-casting and `.select(...)` definitions in the Silver transformation scripts and triggering a **Full Refresh** on the affected Lakeflow pipeline tables.

### 10.5 Retries and Failure Alerts

Lakeflow Jobs are configured to support retries and failure notifications.

The final documentation  include the configured retry policy, notification mechanism, and evidence of failure handling.


### 10.6 Validation and Testing

The following validation checks form part of the project evidence.

| Validation | Expected outcome |
|---|---|
| Bronze source-to-target reconciliation | Source and ingested records reconcile. |
| Repeated pipeline execution | No unintended duplicate records. |
| Silver transaction uniqueness | No duplicate business transaction identifiers under the agreed deduplication rules. |
| Monetary validation | Invalid or negative monetary values are handled according to defined rules. |
| Gold validation | Business metrics reconcile with validated Silver records. |
| Failed-but-debited reconciliation | Reported amounts reconcile with underlying wallet and transaction records. |


---

## 11. Pipeline Orchestration

Lakeflow Declarative Pipelines manage the data transformation dependencies, while Lakeflow Jobs provide the execution and scheduling mechanism.

The intended orchestration flow is:

```text
Lakeflow Job
     |
     v
Bronze Ingestion
     |
     v
Silver Transformations
     |
     v
Gold Transformations
     |
     v
Validation and Analytics
```

The orchestration design will account for:

- Task dependencies.
- Execution scheduling.
- Retry configuration.
- Failure notifications.
- Successful completion monitoring.

The final Job configuration and execution evidence here.

![KoboPay Lakehouse Architecture](images/pipeline.png)

![KoboPay Lakehouse Architecture](images/successful_run.png)


---

## 12. Setup and Execution

This section is intended to make the project reproducible by another engineer.

### 12.1 Prerequisites

Before running the project, the following are required:

- Access to the Azure Databricks workspace.
- Appropriate Unity Catalog permissions.
- Access to the configured ADLS Gen2 storage account.
- Access to the GitHub repository.
- Access to the required source datasets.
- A Databricks environment capable of running the configured Lakeflow Pipelines and Jobs.

### 12.2 Clone the Repository

```bash
git clone https://github.com/KateChukwusom/TeamCommitted_KoboPay_lakehouse.git

cd TeamCommitted_KoboPay_lakehouse
```

### 12.3 Configure the Environment

The following infrastructure components must be configured before execution:

1. Azure Storage Account and required containers.
2. Azure Databricks Access Connector.
3. Unity Catalog external location.
4. Unity Catalog catalog, schemas, and landing volume.
5. Required permissions for the executing identity.

Configuration values and any required parameters will be documented without exposing credentials or secrets.

### 12.4 Configure the Databricks Pipeline

The pipeline source code is maintained under:

```text
pipelines/kobopay_etl_pipeline/
```

The corresponding Lakeflow pipeline configuration must reference the appropriate source files and target catalog.

**Pipeline configuration and execution instructions:** To be completed with the final Databricks deployment configuration.

### 12.5 Execute the Pipeline

Once the environment and pipeline configuration are ready:

1. Verify access to the landing volume.
2. Confirm that the source files are available.
3. Verify the configured pipeline target.
4. Execute the Lakeflow Pipeline.
5. Monitor execution and data quality outcomes.
6. Verify the resulting tables in Unity Catalog.

### 12.6 Execute the Lakeflow Job

The Lakeflow Job configuration will be documented with its task dependencies, scheduling settings, retry policy, and notification configuration.

**Note:** Exact execution commands and configuration values will be added after the final Job setup is documented.

---

## 13. Results and Business Insights

This section will contain the final findings presented to the KoboPay board.

Results must be calculated from validated Gold datasets and reconciled against the underlying Silver records.

### 13.1 Board Question Results

| Board question | Key result | Supporting evidence |
|---|---|---|
| Failure rate by bank | Wema Bank | Dashboard |
| Top transfer corridors | Lagos to Lagos | Dashboard |
| Peak transaction hours | 8:00 pm Lagos Time | Dashboard |
| Suspicious accounts | Heavy failures | Detection rules | 



### 13.2 Bonus Results

| Metric | Result |
|---|---|
| Customers affected by double charges | Pending analysis |
| Total duplicate charges (₦) | Pending analysis |
| Failed-but-debited transactions | Pending analysis |
| Total failed-but-debited amount (₦) | Pending analysis |

### 13.3 Evidence

#### 13.3.1 Link to the Dashboard:

[View the Azure Databricks Dashboard](https://adb-7405617642832210.10.azuredatabricks.net/dashboardsv3/01f1fb3d2a5f1fd1aeb1c96f8d0520c7/published?o=7405617642832210)



The final submission includes:

- Dashboard screenshots.
- Validation and reconciliation results.
- Pipeline execution evidence.

---

## 14. Cost Notes

The platform is developed using Databricks Paid Edition, therefore, its architecture is designed with production cost and monitoring considerations in mind.

The following areas guide our cost-conscious engineering decisions.

### 14.1 Compute Management

Compute selection and ingestion triggers reflect the actual workload rather than defaulting to unnecessarily large or always-on resources.

* **Compute Type Used for Pipeline Execution:** Serverless compute.
* **Size of the Compute:** 2X-Small SQL Warehouse configured with a 5-minute auto-stop timeout.
* **Incremental Trigger Optimization (`availableNow`):** Configured Auto Loader ingestion with `trigger(availableNow=True)` (triggered Lakeflow pipeline execution) rather than continuous 24/7 streaming. This processes all newly arrived files in micro-batches and immediately shuts down compute once caught up, eliminating idle cluster costs.
* **Rationale:** Serverless compute was chosen over dedicated job clusters specifically for this project because it scales automatically to match workload demand, eliminates idle cluster spin-up and teardown overhead, and minimizes overall compute costs when paired with `availableNow` batch-style streaming triggers and aggressive auto-termination.

### 14.2 Job Orchestration & Failure Alerting (`kobopay_job`)

To ensure reliable production execution and rapid incident response, the Lakeflow Declarative Pipeline is orchestrated through a scheduled Databricks Job (`kobopay_job`) configured with targeted email alerting:

* **Alerting Strategy:** Email notifications are enabled strictly on **Failure** events for all core engineering team members (`osakpolorogieriakhi@gmail.com`, `immaculateokoro11@gmail.com`, and `katechisom072@gmail.com`) to prevent notification fatigue while ensuring immediate visibility into pipeline errors.

![KoboPay Lakehouse Architecture](images/image.png)


![KoboPay Lakehouse Architecture](images/failed_alert.png)


### 14.2 Incremental Processing

Auto Loader supports incremental file discovery and processing.

Processing newly discovered files instead of repeatedly reloading the entire source dataset reduces unnecessary computation and storage operations.

### 14.3 Pipeline Scheduling

Pipeline execution frequency reflects the arrival pattern of the source files.

Since the transaction data arrives in weekly batches, scheduling should avoid unnecessary executions when no new data is available.

![KoboPay Lakehouse Architecture](images/Triggers.png)

### 14.4 Table Optimization

As data volumes grow, Delta Lake optimization techniques can improve query performance and storage efficiency.

Potential optimization strategies include:

- `OPTIMIZE` for file compaction and improved data layout.
- Appropriate data organization for frequently queried datasets.
- `VACUUM` for removal of obsolete data files in accordance with retention and recovery requirements.
- Avoiding unnecessary full-table recomputation.

### 14.5 Scaling Considerations

At significantly larger data volumes, approximately 100 times the current workload, the platform would require a reassessment of:

- Compute sizing and autoscaling.
- File sizes and partitioning strategy.
- Query access patterns.
- Incremental transformation strategies.
- Storage retention policies.
- Scheduling frequency and workload concurrency.

Optimization decisions are driven by actual workload measurements rather than introducing additional infrastructure prematurely.

---

## 15. Repository Structure

The repository separates exploration, transformation logic, supporting documentation, and visual references.

```text
TeamCommitted_KoboPay_lakehouse/
│
├── images/
│   ├── Guestusers_on_microsoftentraID.jpeg
│   ├── containers_created_in_storage_account.jpeg
│   ├── external_location_setup_on_databricks.jpeg
│   ├── folders_in_Azure_data_lake.jpeg
│   ├── folders_in_delta_container.jpeg
│   ├── ingestion_to_UCvolumes_from_ADLS.jpeg
│   ├── permissions_databricks_workspace.jpeg
│   ├── permissions_on_microsoftentraID.jpeg
│   ├── permissions_to_access_connector.jpeg
│   └── ruleset_created_to_protect_main_branch.jpeg
│
├── docs/
│   ├── architecture.png
│   └── [additional project documentation]
│
├── notebooks/
│   
│
├── pipelines/
│   └── kobopay_etl_pipeline/
│       │
│       ├── explorations/
│       │    ├── tests
│       │        ├── tests.sql
│       │
│       └── transformations/
│           ├── bronze.py
│           ├── silver.py
│           ├── gold.py
│           └
│
└── README.md
```



## 16. Shared Pipeline Development and Collaboration

### 16.1 The `kobopay_etl_pipeline` Directory

The `kobopay_etl_pipeline` directory serves as the shared source-code location for the KoboPay Lakeflow Declarative Pipeline.

Rather than maintaining separate copies of transformation logic for each team member, we adopted a shared-code development approach. Team members contribute individual Python modules and transformation logic within the same pipeline directory.

This provides a consistent codebase, makes integration easier, and allows the team to review and maintain transformations collectively.



### 16.2 Collaborative Development Model

Our collaborative workflow separates code ownership from pipeline execution.

- **Shared source code:** Team members develop their respective transformation modules within the `kobopay_etl_pipeline` directory.
- **Independent development:** Each team member works on a dedicated Git feature branch.
- **Isolated execution:** Individual pipeline configurations are used to develop, dry-run, and validate transformations against personal sandbox schemas without modifying shared production tables.
- **Code integration:** Once changes have been validated, they are pushed to GitHub through feature branches and submitted for peer review.
- **Shared deployment:** Approved changes are merged into `main` and become available to the team's shared pipeline implementation.

This approach allows multiple engineers to work on the same pipeline codebase without requiring them to execute transformations against the same target schema during development.

### 16.3 Pipeline Source-Code Organization

The pipeline directory separates exploratory work from reusable transformation logic.

```
pipelines/
└── kobopay_etl_pipeline/
    │
    ├── explorations/
    │   └── tests
    |       └── tests.sql
    │
    └── transformations/
        ├── bronze.py
        ├── silver.py
        ├── gold.sql
        
```


### 16.3 Pull Request Workflow

The development process followed:

1. Pull the latest changes from `main`.
2. Create or switch to an individual feature branch.
3. Implement changes within the appropriate pipeline directory.
4. Execute and validate changes in an isolated development schema.
5. Commit changes with meaningful messages.
6. Push the feature branch to GitHub.
7. Open a pull request against `main`.
8. Request peer review.
9. Merge approved changes into `main`.

The `Protect-mainbranch` ruleset enforces controlled integration into the shared branch.


Every team member contributed through regular, meaningful commits.



## 17. Implementation Status

The table below distinguishes completed infrastructure and ingestion work from ongoing engineering and analytical deliverables.

| Component | Status |
|---|---|
| Azure Storage Account and ADLS Gen2 | Completed |
| Storage containers and source directories | Completed |
| Azure Entra ID team access | Configured |
| Databricks Access Connector | Configured |
| Unity Catalog external location | Configured |
| `kobopay` catalog and Bronze schema | Configured |
| Bronze landing volume | Configured |
| Auto Loader ingestion | Completed |
| Five Bronze source tables | Completed |
| Silver transformation modules | Completed |
| Silver data quality validation | Completed |
| Gold analytical models | Pending |
| Lakeflow Job configuration and validation | Pending verification |
| Reliability and repeat-run testing | verified |
| Architecture diagram | Completed |
| Board-level analytical results | Pending |
| Cost configuration evidence | Pending documentation |



## 18. Team Members

**Team Committed**

| Team Member | Role | Key Contributions |
|---|---|---|
| Osakpolor Ogieriakhi | Team Lead & Data Platform Engineer | Led team coordination; provisioned Azure infrastructure, configured storage and Databricks connectivity, implemented data ingestion, and coordinated Lakeflow Jobs orchestration. |
| Kate Chisom | Data Engineer – Transformation & Analytics | Developed data transformation logic, contributed to data quality implementation, and collaborated on business logic development and analytical insights. |
| Immaculate Okoro| Data Engineer – Transformation & Analytics | Developed data transformation logic, contributed to data quality implementation, and collaborated on business logic development and analytical insights. |


### Shared Contributions

All three team members collaborated on business logic implementation, analytical problem-solving, and deriving insights to address KoboPay's business requirements.



## Project Documentation and References

- [Databricks Medallion Architecture](https://docs.databricks.com/aws/en/lakehouse/medallion)
- [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/)
- [Unity Catalog Volumes](https://docs.databricks.com/aws/en/volumes/)
- [Auto Loader](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/)
- [Lakeflow Declarative Pipelines](https://docs.databricks.com/aws/en/ldp/)
- [Lakeflow Pipeline Expectations](https://docs.databricks.com/aws/en/ldp/expectations)
- [Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/)
- [Delta Lake OPTIMIZE](https://docs.databricks.com/aws/en/delta/optimize)
- [Delta Lake VACUUM](https://docs.databricks.com/aws/en/delta/vacuum)



**Team Committed**

*Engineering a reliable data foundation for better financial visibility, operational trust, and informed decision-making at KoboPay.*
