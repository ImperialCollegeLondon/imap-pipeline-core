# IMAP Pipeline Core

IMAP Pipeline Core is a Python data processing pipeline for the IMAP (Interstellar Mapping and Acceleration Probe) mission. It processes magnetometer data from multiple sources (WebPODA, IMAP SDC CDF files API, I-ALiRT API), performs calibration, and manages a  shared folder of file saved in a data store. The data-store data is tracked in a postgres database which also contains some packet data mirrored from CSV and CDF files.

The project uses Prefect for workflow orchestration, Typer for CLI commands, SQLAlchemy ORM with Alembic for database management, and Pydantic for configuration management. It includes a magnetometer calibration toolkit and supports automated testing with pytest.

## Developer setup steps - option 1: Dev Container

clone, install vscode, install docker desktop.

Open Dev Container in Visual Studio Code. Requires the [Dev Containers](https://marketplace.visualstudio.com/items?itemName=ms-vscode-remote.remote-containers) extension.

The container has all your tools installed and ready to go. You can run the tests, build the package, and run the CLI from the terminal in the container.

To use WebPODA APIs, an access token needs to be defined in the environment as `IMAP_WEBPODA_TOKEN`. If this variable exists in WSL's `~/.bashrc` or `~/.zshrc`, then this will be automatically copied over to the Dev Container. The access token needs to be defined as an encrypted string, as explained on the [WebPODA documentation](https://lasp.colorado.edu/ops/imap/poda/#auth).

## Developer setup steps - option 2 manual linux/WSL Setup

1. [Download and install Poetry](https://python-poetry.org/docs/#installation) following the instructions for your OS.
2. Set up the virtual environment:

    ```bash
    poetry install --all-groups --all-extras  # installs testing tools as well as the package dependencies
    ```

3. Activate the virtual environment (alternatively, ensure any python-related command is preceded by `poetry run`):

    ```bash
    source .venv/bin/activate
    ```

4. Install the git hooks:

    ```bash
    pre-commit install
    ```

5. To use the docker /data mount you need a folder on your WSL and a user with a given UID

```bash
# in WSL on your HOST
mkdir -p /mnt/imap-data
sudo adduser -u $IMAP_USERID --disabled-password --gecos "" $IMAP_USERNAME
# you have created the user with the same UID as in the container. now grant the folder to the user
chown -R $IMAP_USERNAME:$IMAP_USERNAME /mnt/imap-data
```

## Build, pack and test

```bash
./build.sh
./pack.sh
```

You can also build a docker image with `./build-docker.sh`

## Using the CLI inside the docker container

```bash
# Using imap-mag CLI:
docker run --entrypoint /bin/sh ghcr.io/imperialcollegelondon/imap-pipeline-core:local-dev -c "imap-mag hello world"

# Using the prefect CLI:
docker run --entrypoint /bin/bash -it --rm -e PREFECT_API_URL=http://prefect:4200/api --network mag-lab-data-platform ghcr.io/imperialcollegelondon/imap-pipeline-core:local-dev -c "prefect --version"


### Deploy to a full Prefect server using a docker container (e.g. from WSL)

From a linux host or WSL (i.e. not in a dev container) you can use the container image to run a deployment:

```bash

./pack.sh
./build-docker.sh

source dev.env

docker run -it --rm \
    --network mag-lab-data-platform \
    --env-file defaults.env \
    --env-file dev.env \
    --entrypoint /bin/bash \
    ghcr.io/imperialcollegelondon/imap-pipeline-core:local-dev \
    -c "python -c 'import prefect_server.workflow; prefect_server.workflow.deploy_flows()'"
```

## Get the prefect server running in a local dev env

**EITHER** Use the start_dev.sh script to start a local prefect server and a local postgres database for the imap app to use.

```bash
start_dev.sh             # Start servers and then deploy all flows
start_dev.sh --no-deploy # Start servers without deploying flows
start_dev.sh --redeploy  # Redeploy flows to server without restarting servers (useful if you have made changes to the flows and just want to redeploy)
```

**OR** use the vscode tasks like `start_servers` that does this for you - see [.vscode/tasks.json](.vscode/tasks.json)

**OR** do it manually as below:

```bash
# in the root of the repo, start a local dev prefect server in a terminal
poetry install
source .venv/bin/activate
prefect server start

# in another terminal start a database for the imap app to use (add -d for detached mode)
docker run --name postgres_imap_dev -e POSTGRES_PASSWORD=postgres -e POSTGRES_USER=postgres -e POSTGRES_DATABASE=imap -p 5432:5432 postgres:17-alpine

# in a third terminal, deploy the imap flows
source .venv/bin/activate
cp defaults.env .env
source .env
python -c 'import prefect_server.workflow; prefect_server.workflow.deploy_flows(local_debug=True)'
# Or perhaps PYTHONPATH=src:$PYTHONPATH python -m prefect_server.workflow --local

# Now open the UI in a browser at http://127.0.0.1:4200/deployments
# Go to the blocks page and make sure to add any credentials such as the web poda auth code
```

## Debugging a prefect flow

This is a the same as the above but instead of calling prefect_server.workflow.deploy_flows in the CLI above, you can use the launch profile "Prefect deploy and run" to do the same thing in vscode with a debugger attached and then run your flow from there.

You can also setup flows to just deploy one at a time for debugging and then use "debug current file". Run F5 inside spiceDownloadFlow.py for example to debug that flow and see the code in the `if __main__` block at the bottom run.

## CLI Commands

All core functionality and logic should be available as simnple CLI commands as well as the usual prefect based flows.

### Fetch I-ALiRT

```bash
export IALIRT_API_KEY=[YOUR_SECRET_HERE!]
export MAG_FETCH_IALIRT_API_URL_BASE=https://ialirt.imap-mission.com/api-key
imap-mag fetch ialirt --instrument mag --start-date 2026-03-01 --end-date '2026-03-01 04:00:00'
imap-mag fetch ialirt --instrument mag_hk --start-date 2026-03-01 --end-date '2026-03-01 04:00:00'
```

### Fetch Binary HK from WebPODA

```bash
export IMAP_WEBPODA_TOKEN=[YOUR_SECRET_HERE!]
imap-mag fetch binary --apid 1063 --start-date 2025-01-02 --end-date 2025-01-03
imap-mag fetch binary --packet SID3_PW --start-date 2025-01-02 --end-date 2025-01-03
imap-mag fetch binary --packet SID3_PW --start-date 2025-01-02 --end-date 2025-01-03 --ert
```

### Fetch Science CDFs from SDC

```bash
export IMAP_API_KEY=[YOUR_SECRET_HERE!]
imap-mag fetch science --level l1b --modes burst --start-date 2025-01-02 --end-date 2025-01-03
imap-mag fetch science --level l2 --modes norm --frame dsrf --start-date 2025-01-02 --end-date 2025-01-03
imap-mag fetch science --level l2 --modes norm --frame dsrf --start-date 2025-01-02 --end-date 2025-01-03 --ingestion-date
```

### Fetch HK telemetry CSVs from WebTCAD LaTiS

Downloads daily CSV files for an analog telemetry item (one file per UTC day) and indexes them in the datastore. Omit `--start-date` / `--end-date` to download new days only based on the last recorded workflow progress.

```bash
export IMAP_WEBPODA_TOKEN=[YOUR_SECRET_HERE!]
export MAG_FETCH_WEBTCAD_API_URL_BASE=https://lasp.colorado.edu/ops/imap/webtcad/latis/dap

# IMAP-Lo pivot platform angle
imap-mag fetch imap-lo-pivot-platform --start-date 2025-01-02 --end-date 2025-01-03

# IMAP-Hi 45 ESA STEP
imap-mag fetch imap-hi45-step --start-date 2025-01-02 --end-date 2025-01-03

# IMAP-Hi 90 ESA STEP
imap-mag fetch imap-hi90-step --start-date 2025-01-02 --end-date 2025-01-03
```

### Process Binary HK to CSV

```bash
imap-mag process data/hk/mag/l0/hsk-pw/2025/01/imap_mag_l0_hsk-pw_20250102_v000.pkts
```

### Publish Calibration to SDC

```bash
export IMAP_API_KEY=[YOUR_SECRET_HERE!]
imap-mag publish imap_mag_l2-norm-offsets_20250102_20250102_v001.cdf
```

### Convert Calibration Layer File Format

Converts existing calibration layer files between csv, parquet and cdf formats.

```bash
imap-mag calibration convert --input-layers '*noop*' --output-layer-data-format csv
```

### Downloading SPICE data from the SDC

```bash
# set keys using ENV vars then download all spice
IMAP_API_KEY=KEY_HERE \
 IMAP_DATA_ACCESS_URL=https://api.imap-mission.com/api-key \
 imap-mag fetch spice \
    --ingest-start-day 2025-09-01 \
    --ingest-end-date 2026-12-31 --latest  # can also add --use-database

# Can also set config using ENV files
source defaults.env
source .env

# The files database defaults to a local SQLite file (db_url in imap-mag-config.yaml,
# .data/imap.db, created on first use). Point it at Postgres instead with:
export SQLALCHEMY_URL=postgresql+psycopg://postgres:postgres@host.docker.internal:5432/imap

imap-mag fetch metakernel --start-time 2025-11-01T00:00:00 --end-time 2025-11-05T23:59:59 --output-path ./metakernels --file-types ck,spk --publish-to-datastore
imap-mag fetch metakernel --start-time 2025-11-01T00:00:00 --end-time 2025-11-05T23:59:59 --publish-to-datastore
imap-mag fetch metakernel --start-time 2025-11-01T00:00:00 --end-time 2025-11-05T23:59:59 --list-files
```

### Sync the files database with heliopuddle

Optionally, the `files` table can be mirrored into a [heliopuddle](https://github.com/ImperialCollegeLondon/heliopuddle) project. Turn it on in the `heliopuddle` section of `imap-mag-config.yaml` (or `MAG_HELIOPUDDLE_ENABLED=true`) and give it a heliopuddle service account with `MAG_HELIOPUDDLE_CLIENT_ID`/`MAG_HELIOPUDDLE_CLIENT_SECRET` (both required). With `shared_datastore: true` the heliopuddle storage location must point at the same data store, and files are registered in place; otherwise their content is uploaded. What to change in heliopuddle (register or upload, accept or overwrite, metadata, delete, retries of busy files) is decided by the heliopuddle client's `sync_file`/`sync_removed`; heliopuddle keeps the hash, size, version and content date (UTC) itself; the metadata holds the row's `file_meta` keys plus `imap_file_id` and `descriptor`. A row whose path is outside the data store (a file archived elsewhere) is skipped.

Once enabled, every insert, update and soft delete of a file record is repeated in heliopuddle as soon as the database commits it. If heliopuddle cannot be updated the operation fails (`fail_on_error`, or `MAG_HELIOPUDDLE_FAIL_ON_ERROR=false` to only log it) but the database change is kept, and the next sync repairs it. A live record whose file is missing from the data store makes the sync fail for that file; set `ignore_missing_imap_files` (or `MAG_HELIOPUDDLE_IGNORE_MISSING_IMAP_FILES=true`) to skip such files with a warning per file instead instead. The heliopuddle-sync flow and `imap-mag heliopuddle sync` also take it per run (`ignore_missing_imap_files` / `--ignore-missing-imap-files`), overriding the setting. Removing a file in heliopuddle also deletes it from its storage location, so with a shared data store a soft-deleted record's file is removed from disk (as the cleanup, archive and convert commands already do).

Tests use heliopuddle's in-memory `FakeHelioPuddleClient` (`heliopuddle.testing`, also available as the `heliopuddle_fake` pytest fixture), so no heliopuddle server is needed.

```bash
# one-off migration of every file record (add --dry-run first to see what would change)
imap-mag heliopuddle sync --full

# re-sync files modified since the last sync (what the heliopuddle-sync flow runs, on IMAP_CRON_HELIOPUDDLE_SYNC)
imap-mag heliopuddle sync
```

### Generating Leinweber Offset

Runs the MATLAB `generate_raw_leinweber_offset` tool for one day and publishes the resulting offsets to `calibration/calculated_offsets/leinweber` in the datastore. Needs the L1C norm science and IMAP-Lo pivot-platform HK covering the window to already be in the datastore.

```bash
# Generate MAGo and MAGi offsets for a 24h window around 1 Aug 2026,
# using the MATLAB repo at the default path in the docker image (/app/matlab/calibration)
imap-mag calibration leinweber --date 2026-08-01 --duration-hours 24

# Point at a local checkout of the MATLAB repo, use a 48h window for MAGo only,
# skip verification for a quicker run, and keep the work folder to inspect afterwards
imap-mag calibration leinweber --date 2026-08-01 \
    --matlab-repo ~/repos/IMAP_MAG_Calibration \
    --duration-hours 48 \
    --sensors MAGo \
    --no-verify \
    --save-mode LocalOnly \
    --no-cleanup-temp-files-after-run
```

#### Via `imap-mag calibrate`

The same offsets can be generated through the general `calibrate` command with `--method leinweber`, taking its settings from a configuration file (YAML file or JSON string) like the other calibration methods. It runs once per day from `--date` to `--end-date`, for the single `--sensor` given.

```yaml
# leinweber.yaml
matlab_repo: /app/matlab/calibration
calibration_matrix_version: 9
input_json_file: calibration_input.json   # relative to the MATLAB repo
duration: 24h                             # required; e.g. 12h, 1d12h
configure_midpoint: USE_12_HRS_AFTER_PIVOT_PLATFORM_MOVEMENT  # or USE_MID_DAY / USE_DATE_AS_IS
verify: true
allow_pivot_platform_extrapolation: false
cleanup_temp_files_after_run: true
```

```bash
imap-mag calibrate --method leinweber --date 2026-08-01 --end-date 2026-08-03 \
    --sensor MAGo --configuration leinweber.yaml --save-mode LocalAndDatabase
```

Notes:

- Leinweber publishes offset CSVs rather than calibration layers, so `--mode`, `--metakernel`, `--version-number-override` and `--layer-data-format` have no effect for this method.
- Temporary files are kept if either `--no-cleanup-temp-files-after-run` is passed or the configuration sets `cleanup_temp_files_after_run: false`.
- `--save-mode` defaults to `LocalOnly` here, whereas `imap-mag calibration leinweber` defaults to `LocalAndDatabase`.
- The Prefect `generate-leinweber-offsets` flow takes the same settings in its `calibration_configuration` parameter; there, an unset `duration` falls back to the `leinweber_duration_hours` Prefect variable.

## Running the pipeline locally + mounting data like

It is possible to mount the data store folder from a local folder such as on box.com and run the pipeline locally with access to real data. This is useful for testing and debugging.

```bash
# in WSL on your HOST
$ mkdir -p /mnt/box
$ sudo mount -t drvfs 'C:\Users\username\box' /mnt/box -o uid=1000,gid=1000
```

Then mount your box folder to /mnt/box in WSL into the imap devcontainer using something like:

```bash
"mounts": [
        ...
        // your data folder on Box already mounted into WSL using something like:
        "source=/mnt/box,target=/mnt/box,type=bind,consistency=cached"
    ],
```

## Using crump to import data

Example 1 - generate a config file for multiple files:

```bash
crump prepare -c imap-db-ingest-config.yaml ./tests/datastore/hk/**/*.csv
```

Example 2 - prepare a section in config file based on a data file:

```bash
crump prepare -c imap-db-ingest-config.yaml --job imap_sc_l1_x286_v ./tests/datastore/hk/**/imap_sc_l1_x286_20251109_v001.csv
```

Example 3 - crump command to ingest data based on a config file section:

```bash
# remove dry-run if you are happy with results!
    DATABASE_URL=postgresql://postgres:postgres@host.docker.internal:5432/imap \
        crump sync --job imap_mag_l1_hsk-procstat_v --dry-run  ./tests/datastore/hk/mag/l1/hsk-procstat/2025/11/imap_mag_l1_hsk-procstat_20251101_v*.csv imap-db-ingest-config.yaml

    crump sync --job imap_mag_l1_hsk-pw_v --dry-run  ./tests/datastore/hk/mag/l1/hsk-pw/2025/11/imap_mag_l1_hsk-pw_20251101_v*.csv imap-db-ingest-config.yaml

    crump sync --job imap_mag_l1_hsk-sci_v --dry-run  ./tests/datastore/hk/mag/l1/hsk-sci/2025/12/imap_mag_l1_hsk-sci_20251206_v001.csv  imap-db-ingest-config.yaml

    crump sync --job imap_mag_l1_hsk-sid15_v  ./tests/datastore/hk/mag/l1/hsk-sid15/2025/11/imap_mag_l1_hsk-sid15_20251101_v001.csv imap-db-ingest-config.yaml

    crump sync -- job imap_mag_l1_hsk-status_v  ./tests/datastore/hk/mag/l1/hsk-status/2025/11/imap_mag_l1_hsk-status_20251101_v001.csv imap-db-ingest-config.yaml
```
