import functools
import logging
import sys
from functools import cache
from logging import Filter, LogRecord
from typing import TYPE_CHECKING, Any, Dict, List

import structlog
from structlog.contextvars import merge_contextvars
from structlog.dev import ConsoleRenderer, set_exc_info
from structlog.processors import (
    JSONRenderer,
    TimeStamper,
    UnicodeDecoder,
    add_log_level,
    format_exc_info,
)
from structlog.stdlib import (
    BoundLogger,
    ExtraAdder,
    LoggerFactory,
    ProcessorFormatter,
    add_logger_name,
)
from structlog.stdlib import get_logger as get_raw_logger
from structlog.typing import EventDict, ExcInfo

from anystore.settings import Settings

try:
    import sentry_sdk
    from sentry_sdk.integrations.logging import LoggingIntegration

    HAS_SENTRY = True
except ImportError:  # optional extra `anystore[sentry]`
    HAS_SENTRY = False

if TYPE_CHECKING:
    from logging import _Level


settings = Settings()

# structlog keys that are not log context
_EVENT_KEYS = {"event", "level", "logger", "timestamp", "exc_info"}
_SENTRY_LEVELS = {"critical": "fatal"}


def get_log_level(level: str | int | None = None) -> "_Level":
    log_level = level or settings.log_level
    if isinstance(log_level, str):
        log_level = getattr(logging, log_level.upper())
    return log_level


def get_logger(name: str, **ctx) -> BoundLogger:
    """Get a structlogger with prepopulated context"""
    logger = get_raw_logger(name)
    if ctx:
        logger.debug = functools.partial(logger.debug, **ctx)
        logger.info = functools.partial(logger.info, **ctx)
        logger.warn = functools.partial(logger.warn, **ctx)
        logger.error = functools.partial(logger.error, **ctx)
        logger.exception = functools.partial(logger.exception, **ctx)
    return logger


def _condensed_traceback(sio, exc_info, limit=5):
    """Format traceback with only the last few frames."""
    import traceback as tb_mod

    exc_type, exc_value, exc_tb = exc_info
    frames = tb_mod.extract_tb(exc_tb)
    frames = frames[-limit:]
    lines = ["Traceback (most recent call last):\n"]
    lines.extend(tb_mod.format_list(frames))
    lines.extend(tb_mod.format_exception_only(exc_type, exc_value))
    sio.write("\n" + "".join(lines))


class _StderrHandler(logging.StreamHandler):
    """StreamHandler that always resolves the *current* ``sys.stderr``.

    The default :class:`logging.StreamHandler` captures the stream object at
    construction time. When that stream is later swapped out and closed – e.g.
    click's ``CliRunner`` isolation buffer or pytest capture – a cached handler
    keeps writing to the now-closed file and every emit raises ``ValueError:
    I/O operation on closed file``. Resolving ``sys.stderr`` lazily on each
    access keeps the handler valid across such swaps. Mirrors the stdlib
    ``logging._StderrHandler`` backing ``logging.lastResort``.
    """

    def __init__(self, level: int | str = logging.NOTSET) -> None:
        # Bypass ``StreamHandler.__init__`` so no concrete stream is bound;
        # ``stream`` below is the single source of truth.
        logging.Handler.__init__(self, level)

    @property
    def stream(self) -> Any:
        return sys.stderr


def _get_exc_info(value: Any) -> ExcInfo | None:
    if isinstance(value, BaseException):
        return (type(value), value, value.__traceback__)
    if isinstance(value, tuple):
        return value
    if value:
        exc_info = sys.exc_info()
        if exc_info[0] is not None:
            return exc_info
    return None


def report_sentry(_: Any, __: str, event_dict: EventDict) -> EventDict:
    """structlog processor: send error events (with their traceback, if any) to
    Sentry and keep lower levels as breadcrumbs. Does nothing without a Sentry
    client configured with a dsn."""
    if not HAS_SENTRY or not sentry_sdk.get_client().dsn:
        return event_dict
    level = str(event_dict.get("level", "info"))
    levelno = logging.getLevelNamesMapping().get(level.upper(), logging.INFO)
    name = event_dict.get("logger")
    if not logging.getLogger(name).isEnabledFor(levelno):
        return event_dict
    message = str(event_dict.get("event", ""))
    sentry_level = _SENTRY_LEVELS.get(level, level)
    context = {
        k: v
        for k, v in event_dict.items()
        if k not in _EVENT_KEYS and not k.startswith("_")
    }
    if levelno < logging.ERROR:
        sentry_sdk.add_breadcrumb(
            category=name, message=message, level=sentry_level, data=context
        )
        return event_dict
    with sentry_sdk.new_scope() as scope:
        for key in settings.sentry_tags:
            if context.get(key) is not None:
                scope.set_tag(key, str(context[key]))
        scope.set_context("log", {"logger": name, "message": message, **context})
        exc_info = _get_exc_info(event_dict.get("exc_info"))
        if exc_info is not None:
            sentry_sdk.capture_exception(exc_info)
        else:
            sentry_sdk.capture_message(message, level=sentry_level)  # type: ignore[arg-type]
    return event_dict


def init_sentry(release: str | None = None) -> bool:
    """Start the Sentry client if `SENTRY_DSN` is set and no client with a dsn
    exists yet, or restart it to report a different `release` (an application's
    version; without one, the sdk reads `SENTRY_RELEASE`). Returns whether errors
    are reported."""
    if not settings.sentry_dsn:
        return False
    if not HAS_SENTRY:
        get_logger(__name__).warning(
            "`SENTRY_DSN` is set but `sentry-sdk` is not installed, install "
            "`anystore[sentry]`"
        )
        return False
    client = sentry_sdk.get_client()
    if not client.dsn or (release and release != client.options["release"]):
        # `report_sentry` sends the log events and breadcrumbs; sentry's own
        # stdlib logging hook would send them again, the structlog ones as raw
        # event dicts
        sentry_sdk.init(
            dsn=settings.sentry_dsn,
            release=release,
            integrations=[
                LoggingIntegration(level=None, event_level=None, breadcrumb_level=None)
            ],
        )
    return True


@cache
def configure_logging(level: int | str | None = None) -> None:
    """Configure log levels and structured logging, and error reporting to
    Sentry if `SENTRY_DSN` is set. The `extra` fields of stdlib log records
    become log context, like structlog's keyword arguments."""
    log_level = get_log_level(level)
    shared_processors: List[Any] = [
        add_log_level,
        add_logger_name,
        # structlog.stdlib.PositionalArgumentsFormatter(),
        # structlog.processors.StackInfoRenderer(),
        merge_contextvars,
        set_exc_info,
        TimeStamper(fmt="iso"),
        # format_exc_info,
        UnicodeDecoder(),
        report_sentry,
    ]

    if settings.log_json:
        shared_processors.append(format_exc_info)
        shared_processors.append(format_json)
        formatter = ProcessorFormatter(
            foreign_pre_chain=[ExtraAdder(), *shared_processors],
            processor=JSONRenderer(),
        )
    else:
        formatter = ProcessorFormatter(
            foreign_pre_chain=[ExtraAdder(), *shared_processors],
            processor=ConsoleRenderer(
                exception_formatter=(
                    structlog.dev.plain_traceback
                    if settings.debug
                    else _condensed_traceback
                )
            ),
        )

    processors = shared_processors + [
        ProcessorFormatter.wrap_for_formatter,
    ]

    # configuration for structlog based loggers
    structlog.configure(
        cache_logger_on_first_use=True,
        # wrapper_class=AsyncBoundLogger,
        wrapper_class=BoundLogger,
        processors=processors,
        context_class=dict,
        logger_factory=LoggerFactory(),
    )

    # handler for low level logs that should be sent to STDERR
    out_handler = _StderrHandler()
    out_handler.setLevel(log_level)
    out_handler.addFilter(_MaxLevelFilter(logging.WARNING))
    out_handler.setFormatter(formatter)
    # handler for high level logs that should be sent to STDERR
    error_handler = _StderrHandler()
    error_handler.setLevel(logging.ERROR)
    error_handler.setFormatter(formatter)

    root_logger = logging.getLogger()
    root_logger.setLevel(log_level)
    root_logger.addHandler(out_handler)
    root_logger.addHandler(error_handler)

    # hide exceptions
    if not settings.debug:

        def _excepthook(exc_type, exc_value, exc_tb):
            log = get_logger(__name__)
            exc_str = str(exc_value)
            if exc_str:
                msg = f"{exc_type.__name__}: {exc_str}"
            else:
                msg = exc_type.__name__
            log.error(
                msg,
                exc_info=(exc_type, exc_value, exc_tb),
            )
            raise SystemExit(1)

        sys.excepthook = _excepthook

    init_sentry()


def format_json(_: Any, __: Any, ed: Dict[str, str]) -> Dict[str, str]:
    """Stackdriver uses `message` and `severity` keys to display logs"""
    ed["message"] = ed.pop("event")
    ed["severity"] = ed.pop("level", "info").upper()
    return ed


class _MaxLevelFilter(Filter):
    def __init__(self, highest_log_level: int) -> None:
        self._highest_log_level = highest_log_level

    def filter(self, record: LogRecord) -> bool:
        return record.levelno <= self._highest_log_level
