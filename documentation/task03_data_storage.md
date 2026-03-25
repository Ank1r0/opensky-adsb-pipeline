# Task 03 — Data Storage

## 1. Storage Choice

The dataset is stored in **Microsoft Azure Blob Storage (ADLS Gen2)**, provisioned under the **Azure for Students** subscription.

| Property | Value |
|---|---|
| Cloud provider | Microsoft Azure |
| Storage type | Azure Data Lake Storage Gen2 (Blob Storage with hierarchical namespace) |
| Storage account | `openskys22734` |
| Region | Poland Central |
| Container | `opensky-data` |
| Performance tier | Standard |
| Replication | Zone-redundant storage (ZRS) |
| Access tier | Hot |

ADLS Gen2 was selected because it is natively compatible with the Hadoop ABFS protocol (`abfss://`), integrates directly with Apache Spark and Azure Synapse Analytics, and provides the scalability required for a 21 GB binary dataset. This choice aligns with the Azure big data story: raw data lands in ADLS, is processed by a Spark-based compute layer, and results are written back as Parquet for downstream analytics and ML.

## 2. What Is Stored

| Blob path | Description | Size |
|---|---|---|
| `raw/20170109_16_anonymized.avro.bz2` | Compressed original dataset (bz2 archive) | ~3.7 GB |
| `raw/20170109_16_anonymized.avro` | Extracted Avro file (full dataset) | ~21 GB |

Both files are stored in the `raw/` prefix, following a data lake zone convention (raw → processed → curated) that will be used in later tasks when cleaned or aggregated versions of the data are produced.

The Avro format preserves the original schema from the OpenSky Network. For the schema and field reference, see [`README.md`](../README.md). For sample records, see [`data_examples/`](../data_examples/).

## 3. How to Access the Data

Credentials are managed via environment variables and must never be committed to the repository. A template is provided in `.env.example`.

### Setup

```bash
# 1. Copy the template
cp .env.example .env

# 2. Fill in your connection string
# Edit .env and set AZURE_STORAGE_CONNECTION_STRING

# 3. Install dependencies
pip install azure-storage-blob python-dotenv tqdm
```

### Scripts

| Script | Purpose | Usage |
|---|---|---|
| `scripts/azure_storage/upload.py` | Uploads dataset files to Azure | `python scripts/azure_storage/upload.py` |
| `scripts/azure_storage/download.py` | Downloads dataset files from Azure to `data/` | `python scripts/azure_storage/download.py` |
| `scripts/azure_storage/list_blobs.py` | Lists all blobs and their sizes in the container | `python scripts/azure_storage/list_blobs.py` |

Both `upload.py` and `download.py` accept a `--bz2-only` flag to operate on the compressed file only (skipping the 21 GB Avro), which is useful when disk space is limited.

All scripts are **idempotent**: they check file size before uploading or downloading and skip files that are already present and match the expected size.

### Credentials note

The connection string (`AZURE_STORAGE_CONNECTION_STRING`) is obtained from the Azure portal under: Storage Account → Access keys → key1 → Connection string. It must be stored in a local `.env` file (which is listed in `.gitignore` and is never committed).

## 4. How This Fits the Project

The pipeline in `main.py` currently acquires data from the OpenSky S3 bucket directly. Azure Blob Storage serves as the **persistent storage layer** for this project going forward:

- **Raw zone** (`raw/`): original Avro files as downloaded — stored in this task.
- **Processed zone** (`processed/`): cleaned and decoded data (Parquet) — planned for the batch processing task.
- **Curated zone** (`curated/`): trajectory outputs, feature-engineered datasets, and ML-ready files — planned for analysis and ML tasks.

This separation mirrors the medallion architecture (raw → processed → curated) commonly used in Azure-based data lakes.

## 5. Infrastructure Provisioning

The storage account was provisioned through the Azure Portal. An ARM (Azure Resource Manager) template was automatically generated during provisioning and is retained here for reference and reproducibility. Key provisioned resources:

- `Microsoft.Storage/storageAccounts` — ADLS Gen2 account (`openskys22734`, ZRS, Poland Central)
- `Microsoft.Storage/storageAccounts/blobServices` — blob service with 7-day soft delete for both blobs and containers
- `Microsoft.Storage/storageAccounts/fileservices` — file service (default configuration)

The ARM template parameters include: storage account name, location, account type (`Standard_ZRS`), kind (`StorageV2`), hierarchical namespace enabled (`isHnsEnabled: true`), TLS 1.2 minimum, HTTPS-only traffic, and blob/container soft delete with 7-day retention.

## 6. Assumptions and Limitations

1. **Credentials are not stored in the repository.** Any team member or evaluator wishing to access the data must obtain the connection string from the account owner or be granted access via Azure RBAC.
2. **Single-region storage.** ZRS replicates data across availability zones within Poland Central. Cross-region replication (GRS) was not enabled as it is unnecessary for a course project.
3. **Hot access tier.** The hot tier is used because the data is actively read during processing tasks. If the project were to enter a long-term archival phase, migrating to the cool or cold tier would reduce costs further.
4. **Full Avro file.** Both the compressed (`.bz2`) and extracted (`.avro`) files are stored. The `.bz2` serves as the source of truth; the `.avro` avoids re-extraction time on each access.
