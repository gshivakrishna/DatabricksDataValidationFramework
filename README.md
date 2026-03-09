# DataQualityFramework

A production-grade Databricks workspace project that validates datasets between CSV and JSON sources using **PySpark, Spark SQL, and pytest**. Designed for enterprise data validation pipelines with support for large-scale datasets, automated validation, and CI/CD integration.

## Architecture

```
DataValidationFramework/
├── notebooks/           # Databricks notebooks (pipeline steps)
├── jobs/               # Databricks job definitions
├── workflows/          # Databricks workflow configurations
├── data/               # Sample CSV and JSON datasets
├── reports/            # Generated validation reports
├── tests/              # pytest validation tests
├── src/                # Reusable Python modules
└── README.md
```

## Features

- **Row count comparison** between CSV and JSON datasets
- **Schema validation** ensuring structural consistency
- **Data comparison** using `exceptAll` for row-level diff
- **Hash-based validation** (SHA256) for scalable large-dataset validation
- **Partition-level validation** for very large datasets
- **Automated HTML reports** and Delta table audit logging
- **Databricks Jobs & Workflows** for orchestration and scheduling

## Quick Start

### 1. Deploy to Databricks

Import this project into [Databricks Repos](https://docs.databricks.com/repos.html) or use the Databricks CLI:

```bash
databricks workspace import_dir . /Workspace/Repos/<your-org>/DataValidationFramework
```

### 2. Run the Validation Pipeline

**Option A: Run via Job**
- Update notebook paths in `jobs/data_validation_job.json` to match your workspace (e.g. `/Repos/<your-org>/DataValidationFramework/notebooks/01_generate_sample_data`)
- Create job: `databricks jobs create --json-file jobs/data_validation_job.json`
- Or use the workflow: `workflows/validation_workflow.json`

**Option B: Run Notebooks Sequentially**
1. `01_generate_sample_data` - Generate synthetic data
2. `02_load_data` - Load CSV/JSON into DataFrames
3. `03_validation_framework` - Core validations
4. `04_hash_validation` - Hash-based comparison
5. `05_partition_validation` - Partition-level validation
6. `06_generate_validation_report` - Generate report

### 3. Run Tests Locally

```bash
pip install -r requirements.txt
pytest tests/ -v
```

**Note:** PySpark 3.4 supports Python 3.8–3.11. For Python 3.12+, use PySpark 3.5+.

## CI/CD Integration

### Git Repository Setup

1. **Connect Git to Databricks Repos**
   - Workspace Settings → Repos → Add Repo
   - Link to your Git provider (GitHub, GitLab, Azure DevOps, Bitbucket)

2. **Branch strategy**: Use `main` for production, feature branches for development

### CI Pipeline Steps

```
1. Developer commits code → Git push
2. CI triggers (GitHub Actions, GitLab CI, Azure Pipelines)
3. Run pytest tests: pytest tests/ -v
4. Optional: Run Spark unit tests in Databricks
5. On success: Merge to main
```

### CD Pipeline Steps

```
1. Merge to main triggers CD
2. Sync Databricks Repos (auto-sync or API call)
3. Deploy/update Databricks Job from jobs/data_validation_job.json
4. Databricks Workflow runs validation pipeline (scheduled or on-demand)
```

### Example GitHub Actions Workflow

```yaml
name: Data Validation CI
on: [push, pull_request]
jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: '3.10'
      - run: pip install pyspark pytest
      - run: pytest tests/ -v
```

### Databricks Repos Sync

Enable auto-sync in Repos or use the Jobs API to trigger:

```bash
# Create/update job via Databricks CLI
databricks jobs create --json-file jobs/data_validation_job.json

# Or use Databricks REST API
curl -X POST https://<workspace>.databricks.com/api/2.0/jobs/create \
  -H "Authorization: Bearer <token>" \
  -d @jobs/data_validation_job.json
```

## Configuration

| Environment Variable | Description |
|---------------------|-------------|
| `DATA_PATH` | Base path for data files (default: `./data`) |
| `REPORTS_PATH` | Path for validation reports (default: `./reports`) |
| `CREATE_MISMATCHES` | Set to `true` for negative testing (intentional mismatches) |

## Schema

Validated datasets use the following schema:
- `id` (integer)
- `name` (string)
- `salary` (integer)

## License

Internal use / Enterprise
