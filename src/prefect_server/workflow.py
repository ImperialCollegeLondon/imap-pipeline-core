import asyncio
import importlib.metadata
import os
import sys

from prefect import aserve, deploy, get_client
from prefect.client.schemas.objects import (
    ConcurrencyLimitConfig,
    ConcurrencyLimitStrategy,
)
from prefect.events import DeploymentEventTrigger
from prefect.exceptions import ObjectNotFound
from prefect.schedules import Cron
from prefect.variables import Variable

from imap_mag.util import CONSTANTS
from prefect_server.applyFlow import apply_flow
from prefect_server.calibrateAndApplyFlow import calibrate_and_apply_flow
from prefect_server.calibrateConvertFlow import calibrate_convert_flow
from prefect_server.calibrateFlow import calibrate_flow
from prefect_server.checkIALiRT import check_ialirt_flow
from prefect_server.constants import PREFECT_CONSTANTS
from prefect_server.databaseCleanupFlow import database_cleanup_flow
from prefect_server.datastoreCleanupFlow import cleanup_datastore_flow
from prefect_server.datastoreIndexerFlow import index_datastore_flow
from prefect_server.fileAnalyserFlow import file_analyser_flow
from prefect_server.generateLeinweberOffsetsFlow import generate_leinweber_offsets_flow
from prefect_server.heliopuddleSyncFlow import heliopuddle_sync_flow
from prefect_server.pollHiEsaStep import (
    poll_hi45_esa_step_flow,
    poll_hi90_esa_step_flow,
)
from prefect_server.pollHK import poll_hk_flow
from prefect_server.pollIALiRT import poll_ialirt_flow
from prefect_server.pollLoPivotPlatform import poll_lo_pivot_platform_flow
from prefect_server.pollNOAA import poll_noaa_flow
from prefect_server.pollScience import poll_science_flow
from prefect_server.pollSpice import poll_spice_flow
from prefect_server.postgresUploadFlow import upload_new_files_to_postgres
from prefect_server.prefectUtils import get_cron_from_env
from prefect_server.publishFlow import publish_flow
from prefect_server.quicklookIALiRT import quicklook_ialirt_flow
from prefect_server.serverConfig import ServerConfig
from prefect_server.uploadSharedDocsFlow import upload_shared_docs_flow


async def get_matlab_license_server():
    return await Variable.aget(
        "matlab_license",
        default=os.getenv("MLM_LICENSE_FILE"),  # type: ignore
    )


async def delete_obsolete_deployments() -> None:
    """Delete deployments from earlier releases that this release no longer has,
    so that deploying to an existing environment also removes them."""
    async with get_client() as client:
        for name in PREFECT_CONSTANTS.OBSOLETE_DEPLOYMENTS:
            try:
                deployment = await client.read_deployment_by_name(name)
            except ObjectNotFound:
                continue
            await client.delete_deployment(deployment.id)
            print(f"Deleted obsolete deployment {name}")


def deploy_flows(local_debug: bool = False):
    asyncio.run(adeploy_flows(local_debug))


async def adeploy_flows(local_debug: bool = False):
    version = importlib.metadata.version("imap-mag")
    print(f"Deploying IMAP Pipeline version {version}")

    await ServerConfig.initialise(local_debug)

    # Docker image and tag, e.g. so-pipeline-core:latest. May include registry, e.g. ghcr.io/imperialcollegelondon/so-pipeline-core:latest
    docker_image = os.getenv(
        "IMAP_IMAGE",
        "ghcr.io/imperialcollegelondon/imap-pipeline-core",
    )
    matlab_docker_image = os.getenv(
        "IMAP_MATLAB_IMAGE",
        "ghcr.io/imperialcollegelondon/imap-pipeline-core/matlab-imap-pipeline-core",
    )
    docker_tag = os.getenv(
        "IMAP_IMAGE_TAG",
        "main",
    )

    matlab_docker_tag = os.getenv(
        "IMAP_MATLAB_IMAGE_TAG",
        "matlab-main",
    )
    # Comma separated docker volumes, e.g. /mnt/imap-data/dev:/data
    docker_volumes = os.getenv("IMAP_VOLUMES", "").split(",")
    # Comma separated docker networks, e.g. mag-lab-data-platform,some-other-network
    docker_networks = os.getenv(
        "DOCKER_NETWORK",
        "mag-lab-data-platform",
    ).split(",")

    matlab_license = await get_matlab_license_server()

    # remove empty strings
    docker_volumes = [x for x in docker_volumes if x]
    docker_networks = [x for x in docker_networks if x]

    shared_job_env_variables = dict(
        {
            PREFECT_CONSTANTS.ENV_VAR_NAMES.DATA_STORE_OVERRIDE: "/data/",
            CONSTANTS.ENV_VAR_NAMES.SDC_URL: os.getenv(CONSTANTS.ENV_VAR_NAMES.SDC_URL),
            PREFECT_CONSTANTS.ENV_VAR_NAMES.SQLALCHEMY_URL: os.getenv(
                PREFECT_CONSTANTS.ENV_VAR_NAMES.SQLALCHEMY_URL
            ),
            PREFECT_CONSTANTS.ENV_VAR_NAMES.PREFECT_LOGGING_EXTRA_LOGGERS: PREFECT_CONSTANTS.DEFAULT_LOGGERS,
            PREFECT_CONSTANTS.ENV_VAR_NAMES.MATLAB_LICENSE: matlab_license,
        }
    )

    # Any MAG_SOME_ENV_VAL  env variables will get propagated to the jobs, overriding shared_job_env_variables
    mag_env_vars = {
        key: value for key, value in os.environ.items() if key.startswith("MAG_")
    }

    # Merge dictionaries with mag_env_vars overriding shared_job_env_variables
    shared_job_env_variables = {**shared_job_env_variables, **mag_env_vars}

    if local_debug:
        shared_job_variables = dict(env=shared_job_env_variables)
        print("Deploying IMAP Pipeline to Prefect with local server")
    else:
        shared_job_variables = dict(
            env=shared_job_env_variables,
            image_pull_policy="IfNotPresent",
            networks=docker_networks,
            volumes=docker_volumes,
        )
        print(
            f"Deploying IMAP Pipeline to Prefect with docker {docker_image}:{docker_tag}\n Networks: {docker_networks}\n Volumes: {docker_volumes}"
        )

    poll_ialirt_deployable = poll_ialirt_flow.to_deployment(
        name=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.POLL_IALIRT,
        cron=get_cron_from_env(PREFECT_CONSTANTS.ENV_VAR_NAMES.POLL_IALIRT_CRON),
        job_variables=shared_job_variables,
        tags=[PREFECT_CONSTANTS.PREFECT_TAG],
        concurrency_limit=ConcurrencyLimitConfig(
            limit=1, collision_strategy=ConcurrencyLimitStrategy.CANCEL_NEW
        ),
    )

    poll_hk_deployable = poll_hk_flow.to_deployment(
        name=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.POLL_HK,
        cron=get_cron_from_env(PREFECT_CONSTANTS.ENV_VAR_NAMES.POLL_HK_CRON),
        job_variables=shared_job_variables
        | {"mem_limit": "8G", "memswap_limit": "10G"},
        tags=[PREFECT_CONSTANTS.PREFECT_TAG],
    )

    poll_spice_deployable = poll_spice_flow.to_deployment(
        name=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.POLL_SPICE,
        cron=get_cron_from_env(PREFECT_CONSTANTS.ENV_VAR_NAMES.POLL_SPICE_CRON),
        job_variables=shared_job_variables,
        tags=[PREFECT_CONSTANTS.PREFECT_TAG],
        work_queue_name=PREFECT_CONSTANTS.QUEUES.LOW_SMALL,
    )

    poll_lo_pivot_platform_deployable = poll_lo_pivot_platform_flow.to_deployment(
        name=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.POLL_LO_PIVOT_PLATFORM,
        cron=get_cron_from_env(
            PREFECT_CONSTANTS.ENV_VAR_NAMES.POLL_LO_PIVOT_PLATFORM_CRON
        ),
        job_variables=shared_job_variables,
        tags=[PREFECT_CONSTANTS.PREFECT_TAG],
        work_queue_name=PREFECT_CONSTANTS.QUEUES.LOW_SMALL,
    )

    poll_hi45_esa_step_deployable = poll_hi45_esa_step_flow.to_deployment(
        name=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.POLL_HI45_ESA_STEP,
        cron=get_cron_from_env(PREFECT_CONSTANTS.ENV_VAR_NAMES.POLL_HI45_ESA_STEP_CRON),
        job_variables=shared_job_variables,
        tags=[PREFECT_CONSTANTS.PREFECT_TAG],
        work_queue_name=PREFECT_CONSTANTS.QUEUES.LOW_SMALL,
    )

    poll_hi90_esa_step_deployable = poll_hi90_esa_step_flow.to_deployment(
        name=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.POLL_HI90_ESA_STEP,
        cron=get_cron_from_env(PREFECT_CONSTANTS.ENV_VAR_NAMES.POLL_HI90_ESA_STEP_CRON),
        job_variables=shared_job_variables,
        tags=[PREFECT_CONSTANTS.PREFECT_TAG],
        work_queue_name=PREFECT_CONSTANTS.QUEUES.LOW_SMALL,
    )

    sci_polling_schedules = []
    timezone = "Europe/London"
    if get_cron_from_env(PREFECT_CONSTANTS.ENV_VAR_NAMES.POLL_L1C_NORM_CRON):
        sci_polling_schedules.append(
            Cron(
                get_cron_from_env(PREFECT_CONSTANTS.ENV_VAR_NAMES.POLL_L1C_NORM_CRON),
                timezone=timezone,
                parameters={
                    "modes": ["norm"],
                    "level": "l1c",
                    "version_str_or_latest": "latest",
                },
                slug=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.POLL_L1C_NORM,
            )
        )
    if get_cron_from_env(PREFECT_CONSTANTS.ENV_VAR_NAMES.POLL_L1B_BURST_CRON):
        sci_polling_schedules.append(
            Cron(
                get_cron_from_env(PREFECT_CONSTANTS.ENV_VAR_NAMES.POLL_L1B_BURST_CRON),
                timezone=timezone,
                parameters={
                    "modes": ["burst"],
                    "level": "l1b",
                    "version_str_or_latest": "latest",
                },
                slug=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.POLL_L1B_BURST,
            )
        )
    if get_cron_from_env(PREFECT_CONSTANTS.ENV_VAR_NAMES.POLL_L2_CRON):
        sci_polling_schedules.append(
            Cron(
                get_cron_from_env(PREFECT_CONSTANTS.ENV_VAR_NAMES.POLL_L2_CRON),
                timezone=timezone,
                parameters={
                    "level": "l2",
                    "reference_frames": ["gse", "rtn"],
                    "version_str_or_latest": "latest",
                },
                slug=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.POLL_L2,
            )
        )
    if get_cron_from_env(PREFECT_CONSTANTS.ENV_VAR_NAMES.POLL_L1D_CRON):
        sci_polling_schedules.append(
            Cron(
                get_cron_from_env(PREFECT_CONSTANTS.ENV_VAR_NAMES.POLL_L1D_CRON),
                timezone=timezone,
                parameters={
                    "level": "l1d",
                    "modes": ["norm"],
                    "reference_frames": ["gse", "rtn"],
                    "version_str_or_latest": "latest",
                },
                slug=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.POLL_L1D + "_norm_only",
            )
        )
        sci_polling_schedules.append(
            Cron(
                get_cron_from_env(PREFECT_CONSTANTS.ENV_VAR_NAMES.POLL_L1D_CRON),
                timezone=timezone,
                parameters={
                    "level": "l1d",
                    "modes": ["burst"],
                    "reference_frames": ["gse", "rtn"],
                    "version_str_or_latest": "latest",
                },
                slug=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.POLL_L1D
                + "_burst_gse_rtn_only",
            )
        )

    noaa_polling_schedules = []
    timezone = "Europe/London"
    for spacecraft in ["SOLAR1", "ACE"]:
        for instrument in ["mag", "wind"]:
            if get_cron_from_env(PREFECT_CONSTANTS.ENV_VAR_NAMES.POLL_NOAA_CRON):
                noaa_polling_schedules.append(
                    Cron(
                        get_cron_from_env(
                            PREFECT_CONSTANTS.ENV_VAR_NAMES.POLL_NOAA_CRON
                        ),
                        timezone=timezone,
                        parameters={
                            "spacecraft": spacecraft,
                            "instrument": instrument,
                        },
                        slug=f"{PREFECT_CONSTANTS.DEPLOYMENT_NAMES.POLL_NOAA}-{spacecraft}-{instrument}",
                    )
                )

    poll_science_deployable = poll_science_flow.to_deployment(
        name=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.POLL_SCIENCE,
        job_variables=shared_job_variables,
        tags=[PREFECT_CONSTANTS.PREFECT_TAG],
        schedules=sci_polling_schedules,
        work_queue_name=PREFECT_CONSTANTS.QUEUES.LOW_SMALL,
    )

    poll_noaa_deployable = poll_noaa_flow.to_deployment(
        name=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.POLL_NOAA,
        job_variables=shared_job_variables,
        tags=[PREFECT_CONSTANTS.PREFECT_TAG],
        schedules=noaa_polling_schedules,
        work_queue_name=PREFECT_CONSTANTS.QUEUES.LOW_SMALL,
    )

    publish_deployable = publish_flow.to_deployment(
        name=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.PUBLISH,
        job_variables=shared_job_variables,
        tags=[PREFECT_CONSTANTS.PREFECT_TAG],
    )

    check_ialirt_deployable = check_ialirt_flow.to_deployment(
        name=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.CHECK_IALIRT,
        cron=get_cron_from_env(PREFECT_CONSTANTS.ENV_VAR_NAMES.CHECK_IALIRT_CRON),
        job_variables=shared_job_variables,
        concurrency_limit=ConcurrencyLimitConfig(
            limit=1, collision_strategy=ConcurrencyLimitStrategy.CANCEL_NEW
        ),
        tags=[PREFECT_CONSTANTS.PREFECT_TAG],
        triggers=[
            DeploymentEventTrigger(
                name="Trigger I-ALiRT validation on I-ALiRT update",
                expect={PREFECT_CONSTANTS.EVENT.IALIRT_HK_UPDATED},
                match_related={
                    "prefect.resource.name": PREFECT_CONSTANTS.FLOW_NAMES.POLL_IALIRT
                },  # type: ignore
                parameters={
                    "files": {
                        "__prefect_kind": "json",
                        "value": {
                            "__prefect_kind": "jinja",
                            "template": "{{ event.payload.files | tojson }}",
                        },
                    },
                },
            ),
        ],
    )

    quicklook_ialirt_deployable = quicklook_ialirt_flow.to_deployment(
        name=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.QUICKLOOK_IALIRT,
        job_variables=shared_job_variables,
        tags=[PREFECT_CONSTANTS.PREFECT_TAG],
        work_queue_name=PREFECT_CONSTANTS.QUEUES.LOW_SMALL,
    )

    upload_deployable = upload_shared_docs_flow.to_deployment(
        name=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.SHAREPOINT_UPLOAD,
        cron=get_cron_from_env(
            PREFECT_CONSTANTS.ENV_VAR_NAMES.IMAP_CRON_SHAREPOINT_UPLOAD
        ),
        job_variables=shared_job_variables,
        tags=[PREFECT_CONSTANTS.PREFECT_TAG],
        concurrency_limit=ConcurrencyLimitConfig(
            limit=1, collision_strategy=ConcurrencyLimitStrategy.CANCEL_NEW
        ),
        work_queue_name=PREFECT_CONSTANTS.QUEUES.LOW_SMALL,
        triggers=[
            DeploymentEventTrigger(
                name="Trigger upload after I-ALiRT poll",
                expect={PREFECT_CONSTANTS.EVENT.FLOW_RUN_COMPLETED},
                match_related={
                    "prefect.resource.name": PREFECT_CONSTANTS.FLOW_NAMES.POLL_IALIRT
                },  # type: ignore
            ),
            DeploymentEventTrigger(
                name="Trigger upload after science poll",
                expect={PREFECT_CONSTANTS.EVENT.FLOW_RUN_COMPLETED},
                match_related={
                    "prefect.resource.name": PREFECT_CONSTANTS.FLOW_NAMES.POLL_SCIENCE
                },  # type: ignore
            ),
            DeploymentEventTrigger(
                name="Trigger upload after APPLY_CALIBRATION",
                expect={PREFECT_CONSTANTS.EVENT.FLOW_RUN_COMPLETED},
                match_related={
                    "prefect.resource.name": PREFECT_CONSTANTS.FLOW_NAMES.APPLY_CALIBRATION
                },  # type: ignore
            ),
        ],
    )

    postgres_upload_deployable = upload_new_files_to_postgres.to_deployment(
        name=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.POSTGRES_UPLOAD,
        cron=get_cron_from_env(
            PREFECT_CONSTANTS.ENV_VAR_NAMES.IMAP_CRON_POSTGRES_UPLOAD
        ),
        job_variables=shared_job_variables,
        concurrency_limit=ConcurrencyLimitConfig(
            limit=1, collision_strategy=ConcurrencyLimitStrategy.CANCEL_NEW
        ),
        work_queue_name=PREFECT_CONSTANTS.QUEUES.LOW_SMALL,
        tags=[PREFECT_CONSTANTS.PREFECT_TAG],
        triggers=[
            DeploymentEventTrigger(
                name="Trigger postgres upload after HK poll",
                expect={PREFECT_CONSTANTS.EVENT.FLOW_RUN_COMPLETED},
                match_related={
                    "prefect.resource.name": PREFECT_CONSTANTS.FLOW_NAMES.POLL_HK
                },
            ),
        ],
    )

    datastore_cleanup_deployable = cleanup_datastore_flow.to_deployment(
        name=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.DATASTORE_CLEANUP,
        cron=get_cron_from_env(
            PREFECT_CONSTANTS.ENV_VAR_NAMES.IMAP_CRON_DATASTORE_CLEANUP
        ),
        job_variables=shared_job_variables,
        concurrency_limit=ConcurrencyLimitConfig(
            limit=1, collision_strategy=ConcurrencyLimitStrategy.CANCEL_NEW
        ),
        work_queue_name=PREFECT_CONSTANTS.QUEUES.LOW_SMALL,
        tags=[PREFECT_CONSTANTS.PREFECT_TAG],
    )

    datastore_indexer_deployable = index_datastore_flow.to_deployment(
        name=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.DATASTORE_INDEXER,
        cron=get_cron_from_env(
            PREFECT_CONSTANTS.ENV_VAR_NAMES.IMAP_CRON_DATASTORE_INDEXER
        ),
        job_variables=shared_job_variables,
        concurrency_limit=ConcurrencyLimitConfig(
            limit=1, collision_strategy=ConcurrencyLimitStrategy.CANCEL_NEW
        ),
        work_queue_name=PREFECT_CONSTANTS.QUEUES.LOW_SMALL,
        tags=[PREFECT_CONSTANTS.PREFECT_TAG],
    )

    database_cleanup_deployable = database_cleanup_flow.to_deployment(
        name=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.DATABASE_CLEANUP,
        job_variables=shared_job_variables,
        work_queue_name=PREFECT_CONSTANTS.QUEUES.LOW_SMALL,
        tags=[PREFECT_CONSTANTS.PREFECT_TAG],
        cron=get_cron_from_env(PREFECT_CONSTANTS.ENV_VAR_NAMES.DATABASE_CLEANUP_CRON),
    )

    heliopuddle_sync_deployable = heliopuddle_sync_flow.to_deployment(
        name=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.HELIOPUDDLE_SYNC,
        cron=get_cron_from_env(
            PREFECT_CONSTANTS.ENV_VAR_NAMES.IMAP_CRON_HELIOPUDDLE_SYNC
        ),
        job_variables=shared_job_variables,
        concurrency_limit=ConcurrencyLimitConfig(
            limit=1, collision_strategy=ConcurrencyLimitStrategy.CANCEL_NEW
        ),
        work_queue_name=PREFECT_CONSTANTS.QUEUES.LOW_SMALL,
        tags=[PREFECT_CONSTANTS.PREFECT_TAG],
    )

    file_analysis_job_variables = shared_job_variables | {
        "mem_limit": "4G",
        "memswap_limit": "4G",
    }

    file_analysis_deployable = file_analyser_flow.to_deployment(
        name=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.FILE_ANALYSER,
        cron=get_cron_from_env(PREFECT_CONSTANTS.ENV_VAR_NAMES.IMAP_CRON_FILE_ANALYSER),
        job_variables=file_analysis_job_variables,
        work_queue_name=PREFECT_CONSTANTS.QUEUES.LOW_BIG,
        tags=[PREFECT_CONSTANTS.PREFECT_TAG],
    )

    matlab_shared_job_variables = shared_job_variables.copy()
    matlab_shared_job_variables["mem_limit"] = "12g"
    matlab_shared_job_variables["memswap_limit"] = "16g"

    calibration_deployable = calibrate_flow.to_deployment(
        name=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.CALIBRATE,
        job_variables=matlab_shared_job_variables,
        work_queue_name=PREFECT_CONSTANTS.QUEUES.LOW_BIG,
        tags=[PREFECT_CONSTANTS.PREFECT_TAG],
    )

    apply_shared_job_variables = shared_job_variables.copy()
    apply_shared_job_variables["mem_limit"] = "6g"
    apply_shared_job_variables["memswap_limit"] = "6g"

    apply_deployable = apply_flow.to_deployment(
        name=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.APPLY_CALIBRATION,
        job_variables=apply_shared_job_variables,
        work_queue_name=PREFECT_CONSTANTS.QUEUES.LOW_BIG,
        tags=[PREFECT_CONSTANTS.PREFECT_TAG],
    )

    calibrate_and_apply_deployable = calibrate_and_apply_flow.to_deployment(
        name=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.CALIBRATE_AND_APPLY,
        job_variables=matlab_shared_job_variables,
        work_queue_name=PREFECT_CONSTANTS.QUEUES.LOW_BIG,
        tags=[PREFECT_CONSTANTS.PREFECT_TAG],
    )

    calibrate_convert_deployable = calibrate_convert_flow.to_deployment(
        name=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.CALIBRATE_CONVERT,
        job_variables=apply_shared_job_variables,
        work_queue_name=PREFECT_CONSTANTS.QUEUES.LOW_BIG,
        tags=[PREFECT_CONSTANTS.PREFECT_TAG],
    )

    generate_leinweber_offsets_deployable = (
        generate_leinweber_offsets_flow.to_deployment(
            name=PREFECT_CONSTANTS.DEPLOYMENT_NAMES.GENERATE_LEINWEBER_OFFSETS,
            cron=get_cron_from_env(
                PREFECT_CONSTANTS.ENV_VAR_NAMES.IMAP_CRON_GENERATE_LEINWEBER_OFFSETS
            ),
            parameters={"split_by_day": True},
            job_variables=matlab_shared_job_variables,
            work_queue_name=PREFECT_CONSTANTS.QUEUES.LOW_BIG,
            tags=[PREFECT_CONSTANTS.PREFECT_TAG],
        )
    )

    matlab_deployables = await asyncio.gather(
        calibration_deployable,
        apply_deployable,
        calibrate_and_apply_deployable,
        calibrate_convert_deployable,
        generate_leinweber_offsets_deployable,
    )

    deployables = await asyncio.gather(
        poll_ialirt_deployable,
        poll_hk_deployable,
        poll_spice_deployable,
        poll_science_deployable,
        poll_lo_pivot_platform_deployable,
        poll_hi45_esa_step_deployable,
        poll_hi90_esa_step_deployable,
        publish_deployable,
        check_ialirt_deployable,
        quicklook_ialirt_deployable,
        upload_deployable,
        postgres_upload_deployable,
        datastore_cleanup_deployable,
        datastore_indexer_deployable,
        poll_noaa_deployable,
        database_cleanup_deployable,
        file_analysis_deployable,
        heliopuddle_sync_deployable,
    )

    for deployable in [*deployables, *matlab_deployables]:
        deployable.version = version

    if local_debug:
        # merge matlab deployables into deployables so they also run locally without docker
        for matlab_deployable in matlab_deployables:
            deployables.append(matlab_deployable)

        for deployable in deployables:
            deployable.work_queue_name = None
            deployable.job_variables = {}

        await aserve(
            *deployables,
        )

    else:
        await delete_obsolete_deployments()

        deploy_ids = await deploy(
            *deployables,  # type: ignore
            work_pool_name=PREFECT_CONSTANTS.DEFAULT_WORKPOOL,
            build=False,
            push=False,
            image=f"{docker_image}:{docker_tag}",
        )  # type: ignore

        matlab_deploy_ids = await deploy(
            *matlab_deployables,  # type: ignore
            work_pool_name=PREFECT_CONSTANTS.DEFAULT_WORKPOOL,
            build=False,
            push=False,
            image=f"{matlab_docker_image}:{matlab_docker_tag}",
        )  # type: ignore

        if len(deploy_ids) != len(deployables) or len(matlab_deploy_ids) != len(  # type: ignore
            matlab_deployables
        ):
            print(f"Incomplete deployment: {deploy_ids} {matlab_deploy_ids}")
            sys.exit(1)


if __name__ == "__main__":
    local_debug = False
    if len(sys.argv) > 1 and sys.argv[1] == "--local":
        local_debug = True

    deploy_flows(local_debug=local_debug)
