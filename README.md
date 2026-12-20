# vtasks: Personal Pipeline
This repository contains my personal data pipeline, built with [Prefect](https://www.prefect.io/), to automate data extraction, transformation, and loading (ETL). The pipeline runs on my NAS and integrates multiple data sources, processing them and exporting the results to [MotherDuck](https://motherduck.com/) for analysis in [Lightdash](https://www.lightdash.com/), whose metrics and dashboards are defined as code in this repo.

## 📌 Pipeline Overview

The pipeline serves two main purposes:

1. **Automation:** Automates repetitive data tasks by extracting data from APIs, cloud services, and other sources.
2. **Analysis:** Loads transformed data into MotherDuck, where Lightdash connects for visualization and insights.

## ⚙️ Prefect Workflow

The pipeline is orchestrated with Prefect, using flows and tasks to manage dependencies and execution. The scheduling logic is defined in `schedules/hourly.py`, ensuring that jobs run on an hourly basis. The execution happens on my NAS.

### Data Flow
1. **Extract:** Data is sourced from various integrations, including MEGA S4, Google Sheets, Google Calendar, APIs, and local files. KeePass backups are copied from MEGA to Dropbox.
2. **Load:** Processed data is exported to MotherDuck for storage and analysis.
3. **Transform:** Data processing is primarily handled using `dbt`, with additional transformations as needed.
4. **Visualization:** Lightdash connects to MotherDuck. Its metrics live in the dbt YAML and its charts and dashboards in `vtasks/vdbt/lightdash/`.

## 📂 Repository Structure

```plaintext
─ vtasks
 ├── common          # Shared utilities and helpers
 ├── jobs            # Individual data extraction and processing jobs
 │   ├── backups     # KeePass copy (MEGA to Dropbox) and backup management
 │   ├── crypto      # Crypto price tracking
 │   ├── gcal        # Google Calendar data processing
 │   ├── gsheets     # Google Sheets integrations
 │   ├── indexa      # Indexa Capital data extraction
 │   └── s4          # MEGA S4 object storage (Money Lover)
 ├── schedules       # Prefect scheduling logic
 │   └─── hourly.py  # Main schedule triggering all jobs hourly
 └── vdbt            # dbt project for data modeling
```

## 🚀 How to Run the Pipeline Locally

> **Note**  
> This project uses **UV** for dependency management and execution.

### Initial Setup

1. **Install UV** (if not installed):
   ```bash
   pip install uv
   ```
2. **Set up the virtual environment:**
   ```bash
   uv venv .venv
   ```
3. **Install dependencies (in editable mode for local development):**
   ```bash
   uv pip install --editable .
   ```
4. **Ensure prek hooks are installed:**
   ```bash
   prek install
   ```

### Update deps

Update dependencies with:
```bash
uv lock --upgrade
uv sync
```

### Running Prefect Schedules

To run the main **hourly** schedule manually:
```bash
uv run python -m vtasks.schedules.hourly
```

### Running Individual Jobs (Subflows)

To run a specific job, use **module-based execution**:
```bash
uv run python -m vtasks.jobs.s4.money_lover
```
This ensures that **relative imports** work correctly.

## 🔐 Secrets

All secrets (API keys, tokens, service-account JSONs) live in [`secrets.yaml`](secrets.yaml), **encrypted at rest** with [`vcrypto`](https://github.com/villoro/vcrypto) (Fernet). The file is safe to commit: keys are plain text, values are encrypted.

The master key is **never** stored in the repo. It is read from the `VTASKS_TOKEN` environment variable:

* **NAS (production):** set in the environment of the Prefect worker.
* **Local machine:** kept in the OS keyring (not in `.bashrc`) and passed only to the process that needs it. Store it once with Python's `keyring` (service `vtasks`, user `VTASKS_TOKEN`) and read it per command:
  ```bash
  VTASKS_TOKEN=$(uvx --with keyring python -I -c "import keyring;print(keyring.get_password('vtasks','VTASKS_TOKEN'),end='')") \
    uv run python -m vtasks.schedules.hourly
  ```
  A small wrapper script around that line keeps it short.

### Usage in code

```python
from vtasks.common.secrets import export_secret
from vtasks.common.secrets import read_secret
from vtasks.common.secrets import save_secret

token = read_secret("INDEXA_TOKEN")             # decrypt a secret
export_secret(".auth/gcal.json", "GCAL_JSON")   # write a secret to a file (e.g. credentials JSONs)
save_secret("NEW_SECRET", "value")              # encrypt and store a secret in secrets.yaml
```

### Adding or changing a secret

1. Make sure `VTASKS_TOKEN` is available in your shell (see above).
2. Run `save_secret("NAME", "value")` from a Python shell with the repo as working directory. It rewrites `secrets.yaml`.
3. Commit `secrets.yaml`. Never commit plaintext credential files.

Files materialized from secrets (such as Google credentials) are written to `.auth/`, which is gitignored.

## 📦 Deployment

> **Note**
> This pipeline is deployed manually to my NAS since I prefer not to grant GitHub Actions access to it. This ensures better control and security over the deployment process.

### Steps for Manual Deployment:

1. Ensure you are connected to Tailscale.
2. Set the Prefect API URL to point to the NAS.
3. Deploy all flows manually using Prefect.

```bash
set PREFECT_API_URL=http://vnas:6003/api # windows
# export PREFECT_API_URL=http://vnas:6003/api # linux

uv run prefect --no-prompt deploy --all
```

### 🔢 Versioning

We follow [semver](https://semver.org/) for the versioning of the project.
In short the version consists of three numbers (M.m.p) where:

* M: major version. Represents breaking changes
* m: minor version. Represents relevant changes
* p: patch version. For fixes without new functionality

You can update those by running:

```bash
uvx bump-my-version bump major && uv sync
uvx bump-my-version bump minor && uv sync
uvx bump-my-version bump patch && uv sync
```

This automates version updates across `prefect.yaml`, `pyproject.toml`, and `vtasks/vdbt/dbt_project.yml`.

## 👤 Author
[Arnau Villoro](https://villoro.com)

## 📜 License
This repository is licensed under [MIT](https://opensource.org/licenses/MIT).

