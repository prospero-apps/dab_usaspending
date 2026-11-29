# USAspending Data Engineering Pipeline

<!-- PROJECT SHIELDS -->
![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Databricks](https://img.shields.io/badge/Platform-Databricks-FF3621?logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Processing-Apache%20Spark-E25A1C?logo=apachespark&logoColor=white)
![GitHub Actions](https://img.shields.io/badge/Automation-GitHub%20Actions-2088FF?logo=githubactions&logoColor=white)

A Databricks lakehouse project for transforming public U.S. federal award data into curated tables and recipient- and agency-level summaries. It includes Declarative Automation Bundle (DAB) definitions, alternative Spark job and Delta Live Tables implementations, local Spark tests, and GitHub Actions deployment workflows.

> **Important:** This repository starts with an `awards.csv` file already staged in a Unity Catalog Volume. It does not download data from USAspending.gov or create the input volume for you.

## Contents

- [At a glance](#at-a-glance)
- [Data and attribution](#data-and-attribution)
- [Architecture](#architecture)
- [Data transformations](#data-transformations)
- [CI and CD](#ci-and-cd)
- [Get started](#get-started)
- [Deploy and run on Databricks](#deploy-and-run-on-databricks)
- [Tests](#tests)
- [Repository layout](#repository-layout)
- [References](#references)

## At a glance

| Area | Details |
|---|---|
| Language and runtime | Python 3.12 |
| Compute and transformation | Apache Spark on Databricks |
| Deployment | Databricks Asset Bundles, also called Declarative Automation Bundles |
| Input | `awards.csv` in a Unity Catalog Volume |
| Curated outputs | Bronze and silver award tables; recipient and agency gold summaries |
| Local tests | Pytest with local PySpark |
| Deployment targets | Development, test, and production |

## Data and attribution

The pipeline is designed around award records published by [USAspending.gov](https://www.usaspending.gov/), the U.S. government's public source for federal spending information. The linked [open-fedspend-data project](https://github.com/ConorsCode/open-fedspend-data) describes a normalized CSV export sourced from USAspending.gov's public API. This repository consumes a CSV with that project's award-field shape; it does not call the API itself.

The source fields include award identifiers, recipient and agency names, obligated award amount, outlays when reported, award type, NAICS and PSC classifications, performance location, dates, description, a USAspending award link, and the source fetch timestamp.

The upstream dataset describes its snapshot as a **rolling seven-day window of contract awards**. It is not a complete historical view of federal spending and does not include grants. Check the upstream project for its current date window, completeness notes, and field semantics. In particular, its `awardAmount` represents an obligated amount, not a contract ceiling or potential value.

The pipeline retains a subset of those fields in its silver table. For example, recipient UEI, outlays, descriptions, award codes, country, and the source URL are present in the bronze schema but are not selected into the silver table. Gold tables aggregate the retained award data.

## Architecture

The source-to-volume steps below are upstream or operator-managed; the Databricks pipeline begins at the volume. The Spark job and notebook job are alternative job definitions, while the DLT pipeline provides a separate declarative implementation.

<!-- mermaid-checked: no \n, no em-dash/en-dash, no {} in labels, subgraphs are id["label"], arrows are -->|"label"|, all subgraphs closed by end, ids unique -->
```mermaid
flowchart TD
    subgraph Upstream["External data source"]
        USA["USAspending.gov"]
        CSV["open-fedspend-data awards.csv"]
    end
    subgraph Lakehouse["Databricks lakehouse"]
        Volume[("Unity Catalog input volume")]
        Bronze[("Bronze awards")]
        Silver[("Silver awards")]
        Recipient[("Recipient summary")]
        Agency[("Agency summary")]
    end

    USA -->|"public award data"| CSV
    CSV -->|"operator stages the file"| Volume
    Volume -->|"CSV ingestion"| Bronze
    Bronze -->|"select and enrich"| Silver
    Silver -->|"aggregate by recipient"| Recipient
    Silver -->|"aggregate by agency"| Agency
```

### Execution options

- **Spark Python job** (`usaspending_etl_pipeline_py`): runs Python tasks for bronze, silver, and the two gold summaries.
- **Notebook job** (`usaspending_etl_pipeline_nb`): runs the corresponding notebook tasks, with a wheel task first.
- **DLT pipeline** (`pipeline_usaspending_etl_pipeline`): runs the declarative notebooks under `usaspending_etl/dlt/`. Its bundle configuration writes to the selected catalog's `default` schema; the Python and notebook jobs instead write to the explicitly named layer schemas.

The job implementations write these tables:

| Layer | Table | Purpose |
|---|---|---|
| Bronze | `<catalog>.01_bronze.awards` | Typed source records with job and processing metadata |
| Silver | `<catalog>.02_silver.awards` | Renamed, selected fields with calculated award duration |
| Gold | `<catalog>.03_gold.recipient_summary` | Maximum duration, maximum and average amount, and award count by recipient |
| Gold | `<catalog>.03_gold.agency_summary` | Maximum duration, maximum and average amount, and award count by awarding agency |

## Data transformations

1. **Bronze:** Reads `/Volumes/<catalog>/00_landing/source_usaspending_data/awards.csv` with an explicit Spark schema. The job implementation adds pipeline, run, task, and processing-time metadata.
2. **Silver:** Reads the bronze awards, calculates `award_duration` in days from the start and end dates, and standardizes selected column names.
3. **Gold:** Groups silver awards by recipient or awarding agency and calculates the maximum duration, maximum amount, average amount, and number of awards.

The job scripts overwrite their destination tables on each run. The bundle defines the catalog per target:

| Target | Catalog |
|---|---|
| `dev` | `usaspending_dev` |
| `test` | `usaspending_test` |
| `prod` | `usaspending_prod` |

## CI and CD

The workflows are defined in `.github/workflows/ci-workflow.yml` and `.github/workflows/cd-workflow.yml`.

<!-- mermaid-checked: no \n, no em-dash/en-dash, no {} in labels, subgraphs are id["label"], arrows are -->|"label"|, all subgraphs closed by end, ids unique -->
```mermaid
flowchart TD
    subgraph CIFlow["Continuous integration"]
        FeaturePush["Push to a feature branch"]
        PullRequest["Pull request to main"]
        Checkout["Checkout and set up Python 3.12"]
        InstallTests["Install test dependencies"]
        Pytest["Run pytest with coverage"]
        Coverage["Upload HTML coverage artifact"]

        FeaturePush --> Checkout
        PullRequest --> Checkout
        Checkout --> InstallTests
        InstallTests --> Pytest
        Pytest --> Coverage
    end
    subgraph CDFlow["Continuous delivery"]
        MainPush["Push to main"]
        DeployTest["Deploy bundle to TEST"]
        DeployProd["Deploy bundle to PROD"]

        MainPush --> DeployTest
        DeployTest --> DeployProd
    end
```

- **CI** runs on pushes to `feature/**` branches and pull requests targeting `main`. It installs `requirements-pyspark.txt`, runs Pytest with source coverage, and uploads the `htmlcov` report as an artifact.
- **CD** runs on pushes to `main`. It deploys the bundle to the GitHub `test` environment first, then deploys to `prod` after the test deployment succeeds. It uses the `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, and `AZURE_CLIENT_SECRET` GitHub Actions secrets; do not put credential values in the repository.
- CI and CD are separate workflows: the CD workflow does not declare a dependency on the CI workflow. Configure branch protection and GitHub environment reviewers as needed for your release policy.
- These workflows deploy resources; the YAML does not define a recurring schedule for running the ETL jobs.

## Get started

### Prerequisites

- Python 3.12
- Git
- A Java runtime compatible with the installed PySpark version for local Spark tests
- `uv` is optional; use it if you prefer the lockfile-based development install
- For Databricks execution: the Databricks CLI, a workspace, Unity Catalog permissions, and an authenticated CLI profile

Clone the repository:

```bash
git clone https://github.com/prospero-apps/dab_usaspending.git
cd dab_usaspending
```

### Create the two Python environments

Use separate environments for Databricks Connect development and local PySpark testing. Keeping them separate avoids mixing the workspace-connected runtime with the local Spark runtime.

#### Windows PowerShell

```powershell
# Databricks Connect development environment
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements-dbc.txt
deactivate

# Local PySpark test environment
py -3.12 -m venv .venv_pyspark
.\.venv_pyspark\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements-pyspark.txt
```

#### macOS or Linux

```bash
# Databricks Connect development environment
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements-dbc.txt
deactivate

# Local PySpark test environment
python3.12 -m venv .venv_pyspark
source .venv_pyspark/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements-pyspark.txt
```

The `.venv` environment is for Databricks Connect and workspace development. Activate `.venv_pyspark` to run the tests locally; its dependencies provide PySpark without Databricks Connect, allowing the test fixture to start a local Spark session.

> If PowerShell blocks activation, use the Python executable directly instead, for example `.\.venv_pyspark\Scripts\python.exe -m pytest`.

If you prefer the lockfile-based setup for the project development environment, `uv sync --dev` creates and syncs `.venv`. Create `.venv_pyspark` separately for local Spark tests.

## Deploy and run on Databricks

### 1. Prepare the input data

Obtain an `awards.csv` matching the schema in the upstream [open-fedspend-data dataset](https://github.com/ConorsCode/open-fedspend-data). In the target catalog, create the landing schema and volume, plus the layer schemas used by the job resources. For the development target, for example:

```sql
CREATE SCHEMA IF NOT EXISTS usaspending_dev.`00_landing`;
CREATE VOLUME IF NOT EXISTS usaspending_dev.`00_landing`.source_usaspending_data;
CREATE SCHEMA IF NOT EXISTS usaspending_dev.`01_bronze`;
CREATE SCHEMA IF NOT EXISTS usaspending_dev.`02_silver`;
CREATE SCHEMA IF NOT EXISTS usaspending_dev.`03_gold`;
```

To download the CSV published by the referenced upstream repository:

```powershell
Invoke-WebRequest -Uri https://raw.githubusercontent.com/ConorsCode/open-fedspend-data/main/data/awards.csv -OutFile .\awards.csv
```

On macOS or Linux:

```bash
curl -L https://raw.githubusercontent.com/ConorsCode/open-fedspend-data/main/data/awards.csv -o awards.csv
```

Upload the CSV to the configured volume path. With an authenticated Databricks CLI profile, the development example is:

```powershell
databricks fs cp .\awards.csv dbfs:/Volumes/usaspending_dev/00_landing/source_usaspending_data/awards.csv
```

For `test` or `prod`, prepare the corresponding catalog and volume and use that target's catalog name. You also need workspace permissions to create and run the configured resources.

### 2. Authenticate and deploy

Install the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install) and authenticate a profile for the workspace. Then validate and deploy the development bundle:

```bash
databricks bundle validate --target dev --profile DEV
databricks bundle deploy --target dev --profile DEV
```

The `dev` target is the default. The `test` and `prod` targets are production-mode deployments and use service principals in the configured GitHub Actions workflow.

### 3. Run a job

After deployment and input setup, run either job implementation:

```bash
databricks bundle run usaspending_etl_pipeline_py --target dev --profile DEV
```

Or run the notebook job:

```bash
databricks bundle run usaspending_etl_pipeline_nb --target dev --profile DEV
```

The DLT pipeline is also deployed as a bundle resource and can be started from the Databricks workspace. Review its run status and output tables in the target catalog.

## Tests

The current unit test suite checks the `get_duration` Spark helper using a local Spark DataFrame. It verifies day differences for several timestamp pairs. These tests do not exercise a live Databricks workspace, ingest the external CSV, or validate a deployed pipeline end to end.

Activate the local test environment and run:

```bash
python -m pytest --disable-warnings --cov=./src --cov-report=html
```

The HTML coverage report is written to `htmlcov/`. For a quick run without coverage:

```bash
python -m pytest
```

## Repository layout

```text
.
├── .github/workflows/       # CI and CD workflows
├── resources/               # Bundle job, pipeline, and cluster definitions
├── src/
│   ├── dab_usaspending/     # Wheel entry point
│   └── usaspending/         # Shared Spark utilities
├── tests/                   # Pytest tests and Spark fixture
├── usaspending_etl/
│   ├── scripts/             # Spark Python job tasks
│   ├── notebooks/           # Notebook job tasks
│   └── dlt/                 # Declarative pipeline notebooks
├── databricks.yml           # Bundle targets and catalog configuration
├── requirements-dbc.txt     # Databricks Connect environment
└── requirements-pyspark.txt # Local Spark and test environment
```

## References

- [USAspending.gov](https://www.usaspending.gov/)
- [USAspending API documentation](https://api.usaspending.gov/docs/)
- [open-fedspend-data](https://github.com/ConorsCode/open-fedspend-data) - upstream dataset reference and field descriptions
- [Databricks Declarative Automation Bundles](https://docs.databricks.com/dev-tools/bundles/index.html)
- [Databricks CLI installation](https://docs.databricks.com/dev-tools/cli/install)
