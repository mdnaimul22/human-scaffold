from __future__ import annotations
from pydantic import Field
from pydantic_settings import BaseSettings


class GitSyncSettings(BaseSettings):
    GITSYNC_ENABLED: bool = Field(default=False, validation_alias="GITSYNC_ENABLED")
    RAW_GITSYNC_DATA_DIR: str = Field(default="data/apps/git", validation_alias="GITSYNC_DATA_DIR")
    GITSYNC_PROJECTS_FILE: str = Field(default="projects.json", validation_alias="GITSYNC_PROJECTS_FILE")
    GITSYNC_AUTOMATION_FILE: str = Field(default="automation.json", validation_alias="GITSYNC_AUTOMATION_FILE")
    GITSYNC_FORWARD_FILE: str = Field(default="forward.json", validation_alias="GITSYNC_FORWARD_FILE")
    GITSYNC_UPSTREAM_FILE: str = Field(default="upstream.json", validation_alias="GITSYNC_UPSTREAM_FILE")
    GITSYNC_MEMORY_FILE: str = Field(default="memory.json", validation_alias="GITSYNC_MEMORY_FILE")

    GIT_AUTO_COMMIT: bool = Field(default=False, validation_alias="GIT_AUTO_COMMIT")
    GIT_AUTO_PUSH: bool = Field(default=False, validation_alias="GIT_AUTO_PUSH")
    GIT_BRANCH: str = Field(default="main", validation_alias="GIT_BRANCH")
    GIT_TIMEOUT_SECONDS: int = Field(default=60, validation_alias="GIT_TIMEOUT_SECONDS")
    SYNC_INTERVAL_MINUTES: int = Field(default=30, validation_alias="SYNC_INTERVAL_MINUTES")
    SYNC_POLL_SECONDS: int = Field(default=10, validation_alias="SYNC_POLL_SECONDS")
