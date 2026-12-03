from __future__ import annotations
from pydantic import Field
from pydantic_settings import BaseSettings


class JobsSettings(BaseSettings):
    JOB_ARTIFACTS_DIR: str = Field(default="tmp/jobs", validation_alias="JOB_ARTIFACTS_DIR")
    JOB_ARTIFACT_URL_TEMPLATE: str = Field(
        default="/api/v1/jobs/{job_id}/artifact",
        validation_alias="JOB_ARTIFACT_URL_TEMPLATE",
    )
    MAX_CONCURRENT_JOBS: int = Field(default=20, validation_alias="MAX_CONCURRENT_JOBS")
    MAX_USER_CONCURRENT_JOBS: int = Field(default=15, validation_alias="MAX_USER_CONCURRENT_JOBS")
    MAX_ACTIVE_JOBS_PER_IP: int = Field(default=5, validation_alias="MAX_ACTIVE_JOBS_PER_IP")
    MAX_QUEUE_DEPTH: int = Field(default=50, validation_alias="MAX_QUEUE_DEPTH")
    MAX_CONCURRENT_IO: int = Field(default=10, validation_alias="MAX_CONCURRENT_IO")
    MAX_CONCURRENT_COMPUTE: int = Field(default=2, validation_alias="MAX_CONCURRENT_COMPUTE")
    MAX_CONCURRENT_LIGHT: int = Field(default=4, validation_alias="MAX_CONCURRENT_LIGHT")
    MAX_CONCURRENT_BACKGROUND: int = Field(default=4, validation_alias="MAX_CONCURRENT_BACKGROUND")

    MAX_FILE_SIZE_MB: int = Field(default=512, validation_alias="MAX_FILE_SIZE_MB")
    JOB_MAX_RUNTIME: int = Field(default=1800, validation_alias="JOB_MAX_RUNTIME")
    TEMP_FILE_TTL_SECONDS: int = Field(default=3600, validation_alias="TEMP_FILE_TTL_SECONDS")
    GUEST_FILE_TTL: int = Field(default=1800, validation_alias="GUEST_FILE_TTL")
    REGISTERED_FILE_TTL: int = Field(default=7200, validation_alias="REGISTERED_FILE_TTL")
    PREMIUM_FILE_TTL: int = Field(default=86400, validation_alias="PREMIUM_FILE_TTL")
