# 🎬 Netflix Titles: End-to-End Azure Lakehouse Platform

### From CSV files on GitHub to business-ready Gold tables, built on a metadata-driven medallion architecture.

![Azure](https://img.shields.io/badge/☁️_Microsoft_Azure-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)
![Data Factory](https://img.shields.io/badge/🏭_Data_Factory-0062AD?style=for-the-badge&logo=microsoftazure&logoColor=white)
![ADLS Gen2](https://img.shields.io/badge/🗄️_ADLS_Gen2-00A4EF?style=for-the-badge&logo=microsoftazure&logoColor=white)
![Databricks](https://img.shields.io/badge/🧱_Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![Auto Loader](https://img.shields.io/badge/🔄_Auto_Loader-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/⚡_PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/🔺_Delta_Lake-00ADD4?style=for-the-badge&logo=delta&logoColor=white)
![DLT](https://img.shields.io/badge/🌊_Delta_Live_Tables-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![Unity Catalog](https://img.shields.io/badge/🛡️_Unity_Catalog-5E5E5E?style=for-the-badge&logo=databricks&logoColor=white)
![Python](https://img.shields.io/badge/🐍_Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Medallion](https://img.shields.io/badge/🥉🥈🥇_Medallion-8A2BE2?style=for-the-badge)
![GitHub](https://img.shields.io/badge/🌿_GitHub-181717?style=for-the-badge&logo=github&logoColor=white)

---

## 🧭 Navigate

[Summary](#-project-summary) · [Architecture](#️-solution-architecture) · [Foundation](#️-phase-1-azure-foundation) · [Ingestion](#-phase-2-metadata-driven-ingestion-with-adf) · [Governance](#-phase-3-governance-and-secure-access) · [Bronze](#-phase-4-bronze-incremental-load-with-auto-loader) · [Silver](#-phase-5-silver-parameterised-transformation) · [Gold](#-phase-6-gold-streaming-tables-with-dlt) · [Orchestration](#-end-to-end-orchestration) · [Roadmap](#-roadmap) · [Learnings](#-what-i-learned)

---

## 🎯 Project Summary

This platform turns raw Netflix CSV files into curated tables for business reporting:

1. 🚚 **Ingest** four lookup files from GitHub with one parameterised ADF pipeline
2. 🔄 **Load** the titles file incrementally with Databricks Auto Loader
3. 🧹 **Refine** all five datasets into Delta tables in the Silver layer
4. 🥇 **Publish** Gold streaming tables through a DLT pipeline
5. 📊 **Serve** the Gold layer to business reporting

### 📂 Datasets

| Dataset | Role | Arrives via |
|---|---|---|
| `netflix_titles` | Core title data | `raw` container → Auto Loader → Bronze |
| `netflix_cast` | Cast | GitHub → ADF → Bronze |
| `netflix_category` | Category | GitHub → ADF → Bronze |
| `netflix_countries` | Country | GitHub → ADF → Bronze |
| `netflix_directors` | Director | GitHub → ADF → Bronze |

**Data origin:** [Tableau Public sample data](https://public.tableau.com/app/learn/sample-data)
**Files fetched from:** [anshlambagit/Netflix_Azure_Data_Engineering_Project](https://github.com/anshlambagit/Netflix_Azure_Data_Engineering_Project)

---

## 🏛️ Solution Architecture

```mermaid
flowchart LR
    GH[🌐 GitHub<br/>4 CSV files] --> ADF[🏭 ADF<br/>netflix pipeline]
    ADF --> B[(🥉 Bronze)]
    R[(📥 Raw<br/>netflix_titles.csv)] --> AL[🔄 Auto Loader] --> B
    B --> NB[⚡ Silver notebooks] --> S[(🥈 Silver<br/>Delta)]
    S --> DLT[🌊 DLT<br/>GOLD_ETL_PIPELINE] --> G[(🥇 Gold<br/>Streaming tables)]
    G --> BI[📊 Business reporting]
    UC[🛡️ Unity Catalog<br/>Access Connector] -.governs.-> B
    UC -.governs.-> S
    UC -.governs.-> G
```

### 🧩 Component responsibilities

| Component | Role |
|---|---|
| **ADLS Gen2** `vivstandardisedzone` | Data lake with `raw`, `bronze`, `silver`, `gold` containers |
| **Azure Data Factory** | Source validation, dynamic ingestion, triggering Databricks |
| **Azure Databricks** | Spark compute, jobs and DLT |
| **Unity Catalog** | Metastore and external locations |
| **Access Connector** | Managed identity for storage access |
| **Delta Lake** | ACID table storage |

### 🧱 Design principles

- **Medallion layering:** each layer has one clear job.
- **Metadata-driven:** file and folder names live in arrays, so a similar dataset is added by configuration, with no new copy or notebook logic.
- **No stored keys:** storage access uses a managed identity.
- **Fail early:** the copy runs only after the titles file is confirmed in `raw`.
- **Right tool per job:** ADF moves data, Databricks transforms it.

---

## ☁️ Phase 1: Azure Foundation

```
vivstandardisedzone
├── raw       ← netflix_titles.csv
├── bronze    ← ingested data
├── silver    ← Delta data + Auto Loader checkpoint
└── gold      ← curated layer
```

<details>
<summary>🔬 <b>Deep dive: why ADLS Gen2 and <code>abfss://</code></b></summary>

- **Hierarchical namespace** provides real directories, atomic directory rename and POSIX-style ACLs, which Spark commit operations benefit from.
- **`abfss://`** is the TLS-secured ABFS driver, addressed as `abfss://<container>@<account>.dfs.core.windows.net/<path>`.
- **`dfs` endpoint** serves the Data Lake Storage Gen2 APIs, as distinct from the `blob` endpoint.
- **One container per layer** gives a clean boundary for access control and lifecycle rules.

</details>

---

## 🚚 Phase 2: Metadata-Driven Ingestion with ADF

### 2.1 Connectivity

| Object | Type | Purpose |
|---|---|---|
| `github_conn` | Linked service, HTTP | GitHub base URL |
| ADLS Gen2 linked service | Linked service | Connects to `vivstandardisedzone` |
| `ds_github` | Dataset, HTTP | Parameterised relative URL |
| `ds_datalake` | Dataset, ADLS Gen2 | Parameterised folder and file in `bronze` |
| `ds_validation` | Dataset, ADLS Gen2 | Points to `raw/netflix_titles.csv` |

### 2.2 Pipeline flow

```mermaid
flowchart LR
    W[🌐 Web<br/>GitHub metadata] --> V[📝 Set Variable<br/>v_github] --> C{✅ Validation<br/>titles file exists?}
    C -->|yes| F[🔁 ForEach<br/>FetchAllFiles] --> CP[📋 Copy Github Data]
```

| Step | Activity | What it does |
|---|---|---|
| 1 | **Web** (GET) | Requests the GitHub source folder |
| 2 | **Set Variable** | Stores the response in `v_github` |
| 3 | **Validation** | Waits for `netflix_titles.csv` in `raw` |
| 4 | **ForEach** | Iterates over the `p_array` parameter |
| 5 | **Copy** | Moves each file from GitHub to Bronze |

### 2.3 Making it dynamic

<details>
<summary>📋 <b>Pipeline parameter <code>p_array</code></b></summary>

```json
[
  { "folder_name": "netflix_cast",      "file_name": "netflix_cast.csv" },
  { "folder_name": "netflix_category",  "file_name": "netflix_category.csv" },
  { "folder_name": "netflix_countries", "file_name": "netflix_countries.csv" },
  { "folder_name": "netflix_directors", "file_name": "netflix_directors.csv" }
]
```
</details>

```text
ForEach items     : @pipeline().parameters.p_array
Source relative URL: anshlambagit/Netflix_Azure_Data_Engineering_Project/refs/heads/main/RawData_AND_Notebooks/@{dataset().filename}
Source file name  : @item().file_name
Sink folder       : @dataset().folder_name
Sink file         : @dataset().file_name
```

<details>
<summary>🔬 <b>Deep dive: ADF execution internals</b></summary>

| Concept | How it applies |
|---|---|
| **Integration Runtime** | Compute that performs the copy between HTTP and ADLS Gen2 |
| **Linked service vs dataset** | The linked service holds the connection; the dataset describes the data and takes parameters |
| **`item()`** | The current ForEach element, so `item().file_name` reads one property |
| **Parameter vs variable** | `p_array` is read-only during a run; `v_github` is set at runtime |
| **ForEach concurrency** | Parallel unless *Sequential* is selected; `batchCount` defaults to 20, maximum 50 |
| **Validation activity** | Rechecks every `sleep` interval until the dataset exists or `timeout` is reached |
| **Activity dependencies** | *Succeeded*, *Failed*, *Skipped* and *Completed* paths |

</details>

---

## 🔐 Phase 3: Governance and Secure Access

1. Created the Azure Databricks workspace and an **Access Connector**
2. Granted the connector **Storage Blob Data Contributor** on the storage account
3. Created a **Unity Catalog metastore**
4. Registered four **external locations**

| External location | Path |
|---|---|
| `raw_ext` | `abfss://raw@vivstandardisedzone.dfs.core.windows.net/` |
| `bronze_ext` | `abfss://bronze@vivstandardisedzone.dfs.core.windows.net/` |
| `silver_ext` | `abfss://silver@vivstandardisedzone.dfs.core.windows.net/` |
| `gold_ext` | `abfss://gold@vivstandardisedzone.dfs.core.windows.net/` |

<details>
<summary>🔬 <b>Deep dive: the Unity Catalog access chain</b></summary>

```mermaid
flowchart LR
    U[User or job] --> UC[Unity Catalog<br/>privilege check] --> EL[External location] --> SC[Storage credential] --> AC[Access Connector<br/>managed identity] --> ST[(ADLS Gen2)]
```

- A **storage credential** wraps the Access Connector's managed identity; an **external location** binds that credential to a storage path.
- Privileges such as `READ FILES`, `WRITE FILES` and `CREATE EXTERNAL TABLE` are granted on the external location with SQL `GRANT`.
- Tables follow the three-level namespace `catalog.schema.table` under the metastore.
- A managed identity means there is **no client secret to store or rotate**.

</details>

---

## 🥉 Phase 4: Bronze, Incremental Load with Auto Loader

Notebook `1_autoloader` picks up new files in `raw` and writes them to `bronze/netflix_titles`.

```python
checkpoint_location = "abfss://silver@vivstandardisedzone.dfs.core.windows.net/checkpoint"

df = spark.readStream\
      .format("cloudFiles")\
      .option("cloudFiles.format", "csv")\
      .option("cloudFiles.schemaLocation", checkpoint_location)\
      .load("abfss://raw@vivstandardisedzone.dfs.core.windows.net")

df.writeStream\
  .option("checkpointLocation", checkpoint_location)\
  .trigger(availableNow=True)\
  .start("abfss://bronze@vivstandardisedzone.dfs.core.windows.net/netflix_titles")
```

| Feature | Benefit |
|---|---|
| `cloudFiles` | Detects new files automatically |
| Checkpoint | Remembers processed files across runs |
| Schema location | Tracks the inferred schema |
| `availableNow=True` | Processes the backlog, then stops, so compute is not left running |

<details>
<summary>🔬 <b>Deep dive: Auto Loader internals</b></summary>

| Topic | Behaviour |
|---|---|
| **File discovery** | Directory listing by default; a file notification mode exists for high file volumes |
| **State** | The checkpoint tracks discovered files in a RocksDB key-value store |
| **Delivery guarantee** | Checkpointing plus the Delta transaction log gives exactly-once writes |
| **Default sink format** | Delta, so `bronze/netflix_titles` is written as a Delta table path |
| **CSV type inference** | Columns are inferred as strings unless `cloudFiles.inferColumnTypes` is enabled |
| **Schema evolution** | In the default `addNewColumns` mode a new column stops the stream; the next run uses the updated schema |
| **Rescued data** | Values that do not fit the schema are captured in `_rescued_data` |
| **Overwritten files** | A file replaced under the same name is not reprocessed unless `cloudFiles.allowOverwrites` is enabled |

</details>

---

## 🥈 Phase 5: Silver, Parameterised Transformation

### 5.1 One notebook, four datasets

`2_silver` takes its source and target from widgets:

```python
dbutils.widgets.text("sourcefolder", "netflix_directors")
dbutils.widgets.text("targetfolder", "netflix_directors")
var_src_folder = dbutils.widgets.get("sourcefolder")
var_trg_folder = dbutils.widgets.get("targetfolder")

df = spark.read.format("csv")\
        .option("header", True)\
        .option("inferSchema", True)\
        .load(f"abfss://bronze@vivstandardisedzone.dfs.core.windows.net/{var_src_folder}")

df.write.format("delta")\
        .mode("append")\
        .option("path", f"abfss://silver@vivstandardisedzone.dfs.core.windows.net/{var_trg_folder}")\
        .save()
```

`3_lookupLocations` publishes the list of folders as a task value:

```python
files = [
    {"sourcefolder": "netflix_directors", "targetfolder": "netflix_directors"},
    {"sourcefolder": "netflix_cast",      "targetfolder": "netflix_cast"},
    {"sourcefolder": "netflix_countries", "targetfolder": "netflix_countries"},
    {"sourcefolder": "netflix_category",  "targetfolder": "netflix_category"},
]

dbutils.jobs.taskValues.set(key="my_arr", value=files)
```

### 5.2 Job: `Bronze_To_Silver`

```mermaid
flowchart LR
    A[1_autoloader] --> L[3_lookupLocations] --> FE[🔁 For each<br/>2_silver] --> N[▶️ Run job<br/>Silver_Transformations]
```

### 5.3 Job: `Silver_Transformations`

A weekday check controls whether the full transformation runs. It runs on **Sundays**; other days take the False branch.

```mermaid
flowchart LR
    W[weekday_lookup] --> C{Sunday?}
    C -->|True| T[silver_titles]
    C -->|True| CA[silver_cast]
    C -->|True| CT[silver_category]
    C -->|True| CO[silver_countries]
    C -->|True| D[silver_directors]
    C -->|False| X[False notebook]
    T --> P[🌊 GOLD_ETL_PIPELINE]
    CA --> P
    CT --> P
    CO --> P
    D --> P
```

The five transformation notebooks run **in parallel**, which shortens the total runtime.

<details>
<summary>🔬 <b>Deep dive: task values, loops and branching</b></summary>

**Reference syntax for passing the array between tasks**

```text
For each input  : {{tasks.<lookup_task_key>.values.my_arr}}
sourcefolder    : {{input.sourcefolder}}
targetfolder    : {{input.targetfolder}}
```

- **Task values** are for small control metadata (JSON up to 48 KiB), not for datasets.
- **Widgets** let one notebook run interactively with defaults, or as a job task with parameters.
- **For each** runs the nested task once per array element, with configurable concurrency.
- **If/else** evaluates a condition and excludes the branch that is not taken.
- **Delta schema enforcement** rejects an append whose schema is incompatible with the table.
- **`inferSchema`** costs an extra pass over the data; an explicit schema is the production-grade alternative.

</details>

---

## 🥇 Phase 6: Gold, Streaming Tables with DLT

`GOLD_ETL_PIPELINE` loads all five Silver datasets into **streaming tables** in the Gold layer.

| Why DLT | Benefit |
|---|---|
| Declarative | You define the tables; the engine manages execution order |
| Streaming tables | Process newly appended data incrementally |
| Built-in lineage | Dependencies are visible in the pipeline graph |

> ℹ️ Databricks now calls DLT **Lakeflow Spark Declarative Pipelines**.

<details>
<summary>🔬 <b>Deep dive: streaming table semantics</b></summary>

- A **streaming table** processes each input row once, with checkpoints managed by the pipeline.
- Streaming reads expect an **append-only source**. Upstream updates or deletes need handling such as `skipChangeCommits` or change data capture.
- A **full refresh** recomputes the table from the source, so the source history must still be available.
- **Triggered mode** processes available data and stops, which suits a batch-orchestrated chain.
- **Expectations** can warn, drop rows or fail the update when a quality rule is violated.

</details>

---

## 🤖 End-to-End Orchestration

```mermaid
sequenceDiagram
    participant ADF as 🏭 ADF pipeline
    participant J1 as Bronze_To_Silver
    participant J2 as Silver_Transformations
    participant DLT as GOLD_ETL_PIPELINE
    ADF->>ADF: Validate and copy files to Bronze
    ADF->>J1: Trigger job
    J1->>J1: Auto Loader, then loop over lookup files
    J1->>J2: Trigger job
    J2->>J2: Weekday check and transformations
    J2->>DLT: Trigger pipeline
    DLT->>DLT: Refresh Gold streaming tables
```

**A single ADF run starts the whole chain.** Business reports are then built on the Gold tables according to business logic.

<details>
<summary>🔬 <b>Deep dive: the Delta Lake foundation</b></summary>

```
<table_path>/
├── _delta_log/          ← ordered JSON commits and Parquet checkpoints
└── part-*.parquet       ← immutable data files
```

- **ACID transactions** come from atomic commits to the log with optimistic concurrency control.
- **Time travel** reads an earlier table version, within the retention window.
- **Performance levers** as data grows: `OPTIMIZE` for compaction, liquid clustering for data skipping and `VACUUM` for cleanup.

</details>

---

## 🧰 Technical Highlights

| Area | Demonstrated |
|---|---|
| **Dynamic ingestion** | Parameterised datasets, array parameter, ForEach |
| **Reliability** | File validation, checkpointing, task dependencies |
| **Incremental processing** | Auto Loader and streaming tables |
| **Workflow design** | Task values, For each, If/else, Run job, parallel tasks |
| **Governance** | Metastore, external locations, managed identity |

---

## 🎤 Architecture Q&A

<details>
<summary><b>Why both ADF and Databricks?</b></summary>
ADF is strong at connecting to sources and orchestrating; Databricks is strong at distributed, code-first transformation.
</details>

<details>
<summary><b>Why Auto Loader instead of a plain <code>spark.read</code>?</b></summary>
It tracks which files were already processed, so reruns do not reload them.
</details>

<details>
<summary><b>How do you add another lookup dataset?</b></summary>
Add an entry to <code>p_array</code> and to the list in <code>3_lookupLocations</code>. Dataset-specific transformation and Gold table logic still need to be written.
</details>

<details>
<summary><b>How is storage secured?</b></summary>
A Databricks Access Connector (managed identity) holds the Storage Blob Data Contributor role, and Unity Catalog external locations control which paths can be used.
</details>

<details>
<summary><b>What happens if a job is rerun?</b></summary>
Auto Loader skips files it has already processed. The Silver notebook appends, so a rerun over the same Bronze data would duplicate rows; idempotent loading is on the roadmap.
</details>

<details>
<summary><b>How is batch processing done with a streaming API?</b></summary>
<code>trigger(availableNow=True)</code> processes everything pending in one or more micro-batches and then stops, combining incremental bookkeeping with batch-style cost.
</details>

<details>
<summary><b>How would you scale this 100×?</b></summary>
Use autoscaling job compute, tune loop concurrency, define explicit schemas, switch Auto Loader to file notifications and cluster large Gold tables on common filter columns.
</details>

---

## 🔭 Roadmap

- [ ] Make Silver loads idempotent so reruns never duplicate rows
- [ ] Move the Auto Loader checkpoint out of the Silver data container
- [ ] Use the GitHub REST API for real file metadata and act on it
- [ ] Add DLT expectations for data quality
- [ ] Add failure alerts and monitoring
- [ ] Add CI/CD for ADF and Databricks
- [ ] Publish a Power BI dashboard on the Gold layer

---

## 🎓 What I Learned

### 🏗️ Architecture and design thinking
- **Layers are contracts.** `raw` is the landing zone, Bronze holds ingested data, Silver holds Delta datasets and Gold is what consumers read. Clear ownership per layer makes failures easier to isolate.
- **Separate orchestration from compute.** ADF decides *when* data moves; Databricks decides *how* it is transformed. Each can change without redesigning the other.
- **Match the pattern to the data.** The titles file uses incremental discovery with Auto Loader, while the four lookup files use a metadata-driven batch copy.
- **Design for reruns, not just the first run.** `append` is simple, but replaying the same input duplicates rows. Idempotency has to be a design decision, using keys, `MERGE` or change data capture, with downstream streaming reads in mind.

### 🏭 Azure Data Factory
- **Metadata-driven ingestion:** one ForEach and one Copy activity replace four hard-coded copies, so onboarding a file becomes a configuration change.
- **Separation of concerns:** linked services define connectivity, datasets define data shape and location, and pipelines define behaviour.
- **Dependency gating:** the Validation activity stops downstream work until a required file exists.
- **Observability versus control:** capturing a response in a variable records it, but it only protects the pipeline when a condition acts on it.

### 🔄 Incremental ingestion
- **Checkpoints are state.** Losing or sharing one affects what gets reprocessed, so it deserves a dedicated, stable location.
- **Incremental logic without an always-on cluster:** `availableNow=True` processes pending files and stops.
- **Schema is a risk to manage:** inference is convenient, while evolution settings and rescued data decide what happens when a source changes.

### ⚙️ Workflow orchestration
- **Dynamic fan-out:** a lookup notebook publishes an array through task values, and For each runs one parameterised notebook per element.
- **Conditional execution:** If/else turns a business calendar rule (Sunday processing) into a visible branch in the workflow.
- **Modular jobs:** separate Bronze-to-Silver, Silver transformation and Gold stages are easier to test and rerun than one large notebook.
- **Parallelism with dependencies:** independent datasets run side by side, and Gold starts after the transformations it depends on.

### 🔐 Security and governance
- **Identity over secrets:** a managed identity through the Access Connector removes keys from code and rotation from operations.
- **Two permission planes:** Azure RBAC controls what the connector can do in storage; Unity Catalog privileges control what users can do through Databricks.
- **Least privilege as a target:** external locations per container allow access to be granted layer by layer.

### 🔺 Lakehouse and serving
- **Delta adds reliability to a data lake** through a transaction log, ACID commits and schema enforcement.
- **Declarative pipelines shift the focus** from writing execution order to defining the tables you want.
- **Streaming tables carry assumptions:** they expect append-only sources, which shapes how upstream layers may be written.
- **Gold is a product.** It should be shaped around business questions, with quality rules and clear ownership.

### 🧭 Architect's takeaways

| Decision | Benefit | Trade-off |
|---|---|---|
| ADF plus Databricks | Strengths of both | Two platforms to deploy and monitor |
| Parameterised notebook and pipeline | Less duplicated code | A shared change affects every dataset |
| Append to Silver | Simple and streaming-friendly | Needs deduplication for reruns |
| Sunday-only transformation | Less compute usage | Data is less fresh during the week |
| Chained jobs | One trigger runs the flow | Failures must be traced across stages |

---

<div align="center">

**Built by Vivek** · Future Data Architect 🚀

</div>
