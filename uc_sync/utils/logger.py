"""
Structured JSON logger for UC Sync DR operations.

Features:
- Structured JSON output via structlog
- Correlation ID (UUID) per sync run
- Component field for easy filtering
- ISO8601 timestamps
- Rotating file handler (logs/uc_sync.log)
- Azure Monitor Log Analytics integration
"""

import logging
import logging.handlers
import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import structlog
from structlog.types import FilteringBoundLogger

# ---------------------------------------------------------------------------
# Azure Monitor ingestion (optional - only if configured)
# ---------------------------------------------------------------------------

_AZURE_MONITOR_ENABLED: bool = False

try:
    from azure.monitor.ingestion import LogsIngestionClient
    from azure.identity import ClientSecretCredential

    _LA_WORKSPACE_ID = os.getenv("LOG_ANALYTICS_WORKSPACE_ID", "")
    _LA_KEY = os.getenv("LOG_ANALYTICS_KEY", "")
    _LA_DCE_ENDPOINT = os.getenv("LOG_ANALYTICS_DCE_ENDPOINT", "")
    _LA_DCR_ID = os.getenv("LOG_ANALYTICS_DCR_ID", "")
    _LA_STREAM_NAME = os.getenv("LOG_ANALYTICS_STREAM_NAME", "Custom-UCSyncLogs_CL")

    if _LA_DCE_ENDPOINT and _LA_DCR_ID:
        _AZURE_MONITOR_ENABLED = True
except ImportError:
    pass


class AzureMonitorHandler(logging.Handler):
    """Custom logging handler that ships log records to Azure Monitor Log Analytics."""

    def __init__(self, workspace_id: str, dce_endpoint: str, dcr_id: str, stream_name: str) -> None:
        super().__init__()
        self._workspace_id = workspace_id
        self._dce_endpoint = dce_endpoint
        self._dcr_id = dcr_id
        self._stream_name = stream_name
        self._client: Optional[LogsIngestionClient] = None
        self._init_client()

    def _init_client(self) -> None:
        """Initialise Azure Monitor ingestion client using environment credentials."""
        try:
            credential = ClientSecretCredential(
                tenant_id=os.environ["PRIMARY_TENANT_ID"],
                client_id=os.environ["PRIMARY_SP_CLIENT_ID"],
                client_secret=os.environ["PRIMARY_SP_CLIENT_SECRET"],
            )
            self._client = LogsIngestionClient(endpoint=self._dce_endpoint, credential=credential)
        except Exception:
            self._client = None

    def emit(self, record: logging.LogRecord) -> None:
        """Ship a log record to Log Analytics."""
        if self._client is None:
            return
        try:
            body = [
                {
                    "TimeGenerated": datetime.now(timezone.utc).isoformat(),
                    "Level": record.levelname,
                    "Message": self.format(record),
                    "Logger": record.name,
                    "Component": getattr(record, "component", "uc_sync"),
                    "CorrelationId": getattr(record, "correlation_id", ""),
                }
            ]
            self._client.upload(rule_id=self._dcr_id, stream_name=self._stream_name, logs=body)
        except Exception:
            self.handleError(record)


# ---------------------------------------------------------------------------
# Root logging configuration
# ---------------------------------------------------------------------------

def _configure_standard_logging(log_level: int = logging.INFO) -> None:
    """Configure stdlib logging with rotating file and stdout handlers."""
    log_dir = Path("logs")
    log_dir.mkdir(parents=True, exist_ok=True)

    root = logging.getLogger()
    root.setLevel(log_level)

    # Remove existing handlers
    root.handlers.clear()

    # --- stdout handler (JSON) ---
    stdout_handler = logging.StreamHandler(sys.stdout)
    stdout_handler.setLevel(log_level)
    root.addHandler(stdout_handler)

    # --- Rotating file handler ---
    file_handler = logging.handlers.RotatingFileHandler(
        filename=log_dir / "uc_sync.log",
        maxBytes=50 * 1024 * 1024,  # 50 MB
        backupCount=10,
        encoding="utf-8",
    )
    file_handler.setLevel(log_level)
    root.addHandler(file_handler)

    # --- Azure Monitor handler ---
    if _AZURE_MONITOR_ENABLED:
        az_handler = AzureMonitorHandler(
            workspace_id=_LA_WORKSPACE_ID,
            dce_endpoint=_LA_DCE_ENDPOINT,
            dcr_id=_LA_DCR_ID,
            stream_name=_LA_STREAM_NAME,
        )
        az_handler.setLevel(logging.WARNING)  # Only WARNING+ to Azure Monitor
        root.addHandler(az_handler)


def _configure_structlog() -> None:
    """Configure structlog with JSON renderer and stdlib integration."""
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.stdlib.add_logger_name,
            structlog.stdlib.add_log_level,
            structlog.stdlib.PositionalArgumentsFormatter(),
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.processors.UnicodeDecoder(),
            structlog.processors.JSONRenderer(),
        ],
        context_class=dict,
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

_initialized: bool = False


def initialize_logging(log_level: int = logging.INFO) -> None:
    """Initialize structured logging. Call once at application startup."""
    global _initialized
    if _initialized:
        return
    _configure_standard_logging(log_level)
    _configure_structlog()
    _initialized = True


def get_logger(component: str, correlation_id: Optional[str] = None) -> FilteringBoundLogger:
    """
    Return a structured logger bound with component and correlation_id context.

    Args:
        component: Name of the component (e.g. 'sync_tables', 'failover').
        correlation_id: Optional UUID string to correlate log entries across a run.
                        If not provided, a new UUID is generated.

    Returns:
        A structlog BoundLogger instance.
    """
    if not _initialized:
        initialize_logging()

    cid = correlation_id or str(uuid.uuid4())

    # Bind context variables so all log calls in this run carry them
    structlog.contextvars.clear_contextvars()
    structlog.contextvars.bind_contextvars(
        correlation_id=cid,
        component=component,
    )

    return structlog.get_logger(component).bind(
        correlation_id=cid,
        component=component,
    )


def new_correlation_id() -> str:
    """Generate a new UUID4 correlation ID for a sync run."""
    return str(uuid.uuid4())
