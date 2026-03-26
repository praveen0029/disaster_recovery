"""
Dual workspace client for DR synchronization operations.

Provides a unified interface for operating against both primary and secondary
Databricks workspaces simultaneously using OAuth M2M (service principal) auth.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Optional

from databricks.sdk import WorkspaceClient
from databricks.sdk.config import Config

from .logger import get_logger

logger = get_logger("workspace_client")


# ---------------------------------------------------------------------------
# Configuration dataclass
# ---------------------------------------------------------------------------

@dataclass
class WorkspaceConfig:
    """Configuration for a single Databricks workspace connection."""

    host: str
    client_id: str
    client_secret: str
    tenant_id: str
    name: str = "workspace"  # Human-readable label for logging

    @classmethod
    def from_env_primary(cls) -> "WorkspaceConfig":
        """
        Load primary workspace configuration from environment variables.

        Required env vars:
            PRIMARY_WORKSPACE_URL
            PRIMARY_SP_CLIENT_ID
            PRIMARY_SP_CLIENT_SECRET
            PRIMARY_TENANT_ID
        """
        return cls(
            host=_require_env("PRIMARY_WORKSPACE_URL"),
            client_id=_require_env("PRIMARY_SP_CLIENT_ID"),
            client_secret=_require_env("PRIMARY_SP_CLIENT_SECRET"),
            tenant_id=_require_env("PRIMARY_TENANT_ID"),
            name="primary",
        )

    @classmethod
    def from_env_secondary(cls) -> "WorkspaceConfig":
        """
        Load secondary workspace configuration from environment variables.

        Required env vars:
            SECONDARY_WORKSPACE_URL
            SECONDARY_SP_CLIENT_ID
            SECONDARY_SP_CLIENT_SECRET
            SECONDARY_TENANT_ID
        """
        return cls(
            host=_require_env("SECONDARY_WORKSPACE_URL"),
            client_id=_require_env("SECONDARY_SP_CLIENT_ID"),
            client_secret=_require_env("SECONDARY_SP_CLIENT_SECRET"),
            tenant_id=_require_env("SECONDARY_TENANT_ID"),
            name="secondary",
        )


# ---------------------------------------------------------------------------
# Dual workspace client
# ---------------------------------------------------------------------------

class DualWorkspaceClient:
    """
    Manages authenticated connections to both primary and secondary workspaces.

    Uses OAuth M2M (service principal) authentication - NOT personal access tokens.
    PATs cannot be securely exported from Databricks; M2M is the correct approach
    for automated DR operations.

    Usage:
        config_primary = WorkspaceConfig.from_env_primary()
        config_secondary = WorkspaceConfig.from_env_secondary()

        with DualWorkspaceClient(config_primary, config_secondary) as client:
            catalogs = list(client.primary.catalogs.list())
    """

    def __init__(
        self,
        primary_config: WorkspaceConfig,
        secondary_config: WorkspaceConfig,
    ) -> None:
        """
        Initialise dual workspace client.

        Args:
            primary_config: Connection configuration for the primary workspace.
            secondary_config: Connection configuration for the secondary workspace.
        """
        self._primary_config = primary_config
        self._secondary_config = secondary_config
        self._primary: Optional[WorkspaceClient] = None
        self._secondary: Optional[WorkspaceClient] = None
        self._log = get_logger("workspace_client")

    def _build_client(self, config: WorkspaceConfig) -> WorkspaceClient:
        """
        Build a WorkspaceClient using OAuth M2M credentials.

        Args:
            config: Workspace configuration.

        Returns:
            Authenticated WorkspaceClient instance.

        Raises:
            EnvironmentError: If required configuration is missing.
            Exception: If authentication fails.
        """
        self._log.info(
            "Initializing workspace client",
            workspace=config.name,
            host=config.host,
        )

        sdk_config = Config(
            host=config.host,
            azure_client_id=config.client_id,
            azure_client_secret=config.client_secret,
            azure_tenant_id=config.tenant_id,
        )

        return WorkspaceClient(config=sdk_config)

    @property
    def primary(self) -> WorkspaceClient:
        """Lazily initialised primary workspace client."""
        if self._primary is None:
            self._primary = self._build_client(self._primary_config)
        return self._primary

    @property
    def secondary(self) -> WorkspaceClient:
        """Lazily initialised secondary workspace client."""
        if self._secondary is None:
            self._secondary = self._build_client(self._secondary_config)
        return self._secondary

    def health_check(self) -> dict[str, bool]:
        """
        Verify connectivity to both workspaces.

        Pings each workspace by listing current user info. A workspace
        is considered healthy if the API call succeeds.

        Returns:
            Dict with keys 'primary' and 'secondary', each mapping to bool.

        Example:
            health = client.health_check()
            # {'primary': True, 'secondary': True}
        """
        result: dict[str, bool] = {}

        for label, ws_client, config in [
            ("primary", self.primary, self._primary_config),
            ("secondary", self.secondary, self._secondary_config),
        ]:
            try:
                me = ws_client.current_user.me()
                self._log.info(
                    "Workspace health check passed",
                    workspace=label,
                    host=config.host,
                    user=me.user_name,
                )
                result[label] = True
            except Exception as exc:
                self._log.error(
                    "Workspace health check failed",
                    workspace=label,
                    host=config.host,
                    error=str(exc),
                )
                result[label] = False

        return result

    def __enter__(self) -> "DualWorkspaceClient":
        """Context manager entry - eagerly initialise both clients."""
        _ = self.primary
        _ = self.secondary
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        """Context manager exit - nothing to clean up for SDK clients."""
        self._log.debug("DualWorkspaceClient context exiting")

    @classmethod
    def from_env(cls) -> "DualWorkspaceClient":
        """
        Convenience constructor loading both configs from environment variables.

        Returns:
            DualWorkspaceClient configured from environment.
        """
        return cls(
            primary_config=WorkspaceConfig.from_env_primary(),
            secondary_config=WorkspaceConfig.from_env_secondary(),
        )


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _require_env(name: str) -> str:
    """
    Read a required environment variable.

    Args:
        name: Environment variable name.

    Returns:
        The value of the environment variable.

    Raises:
        EnvironmentError: If the variable is not set or empty.
    """
    value = os.getenv(name, "").strip()
    if not value:
        raise EnvironmentError(
            f"Required environment variable '{name}' is not set. "
            "Check your .env file or CI/CD variable group configuration."
        )
    return value
