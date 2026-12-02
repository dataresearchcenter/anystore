import logging

import pytest
import sentry_sdk

from anystore import logging as anylogging
from anystore.logging import configure_logging, get_logger, init_sentry, report_sentry


@pytest.fixture
def sentry_events():
    events: list[dict] = []

    def _capture(event, _):
        events.append(event)
        return None  # drop instead of sending

    sentry_sdk.init(
        dsn="https://key@sentry.invalid/1",
        before_send=_capture,
        default_integrations=False,
    )
    yield events
    sentry_sdk.init()  # no dsn: inactive client


def test_logging_sentry_message(sentry_events, caplog):
    caplog.set_level(logging.INFO, logger="anystore.test")
    report_sentry(
        None, "info", {"event": "fetching", "level": "info", "logger": "anystore.test"}
    )
    report_sentry(
        None,
        "debug",
        {"event": "too verbose", "level": "debug", "logger": "anystore.test"},
    )
    assert not sentry_events

    report_sentry(
        None,
        "error",
        {
            "event": "boom",
            "level": "error",
            "logger": "anystore.test",
            "dataset": "my_dataset",
            "url": "https://example.org",
            "_record": "internal",
        },
    )
    assert len(sentry_events) == 1
    event = sentry_events[0]
    assert event["message"] == "boom"
    assert event["level"] == "error"
    assert event["tags"] == {"dataset": "my_dataset"}
    context = event["contexts"]["log"]
    assert context["url"] == "https://example.org"
    assert context["logger"] == "anystore.test"
    assert "_record" not in context
    crumbs = [c["message"] for c in event["breadcrumbs"]["values"]]
    assert crumbs == ["fetching"]


def test_logging_sentry_exception(sentry_events):
    try:
        raise ValueError("broken")
    except ValueError:
        report_sentry(
            None,
            "exception",
            {"event": "failed", "level": "error", "exc_info": True},
        )
    assert len(sentry_events) == 1
    (exc,) = sentry_events[0]["exception"]["values"]
    assert exc["type"] == "ValueError"
    assert exc["value"] == "broken"
    assert sentry_events[0]["contexts"]["log"]["message"] == "failed"


def test_logging_sentry_structlog(sentry_events):
    configure_logging()
    log = get_logger("anystore.test", dataset="my_dataset")
    log.error("boom", foo=1)
    try:
        raise KeyError("missing")
    except KeyError as e:
        log.error("failed", exc_info=e)
    assert len(sentry_events) == 2
    assert sentry_events[0]["message"] == "boom"
    assert sentry_events[0]["tags"]["dataset"] == "my_dataset"
    assert sentry_events[0]["contexts"]["log"]["foo"] == 1
    assert sentry_events[1]["exception"]["values"][0]["type"] == "KeyError"


def test_logging_sentry_stdlib_extra(sentry_events):
    configure_logging()
    logging.getLogger("anystore.test.stdlib").error(
        "job failed", extra={"dataset": "my_dataset", "action": "job_error"}
    )
    assert len(sentry_events) == 1
    event = sentry_events[0]
    assert event["message"] == "job failed"
    assert event["tags"] == {"dataset": "my_dataset"}
    assert event["contexts"]["log"]["action"] == "job_error"


def test_logging_sentry_inactive():
    assert not sentry_sdk.get_client().dsn
    event = {"event": "boom", "level": "error"}
    assert report_sentry(None, "error", event) is event


def test_logging_init_sentry(monkeypatch):
    monkeypatch.setattr(anylogging.settings, "sentry_dsn", None)
    assert init_sentry() is False

    monkeypatch.setattr(anylogging.settings, "sentry_dsn", "https://k@sentry.invalid/1")
    monkeypatch.setattr(anylogging, "HAS_SENTRY", False)
    assert init_sentry() is False

    monkeypatch.setattr(anylogging, "HAS_SENTRY", True)
    try:
        assert init_sentry() is True
        assert sentry_sdk.get_client().dsn == "https://k@sentry.invalid/1"
        # an application started later passes its version
        assert init_sentry(release="app@1.0") is True
        assert sentry_sdk.get_client().options["release"] == "app@1.0"
        # the release-less call from `configure_logging` keeps it
        assert init_sentry() is True
        assert sentry_sdk.get_client().options["release"] == "app@1.0"
    finally:
        sentry_sdk.init()


def test_logging_init_sentry_no_logging_hook(monkeypatch):
    # only `report_sentry` reports: sentry's own stdlib logging hook (active
    # even for a logger without handlers) must neither add events nor crumbs
    reported: list = []
    sentry_init = sentry_sdk.init

    def _init(**kwargs):
        sentry_init(
            **kwargs,
            before_send=lambda event, _: reported.append(event),
            before_breadcrumb=lambda crumb, _: reported.append(crumb),
        )

    monkeypatch.setattr(sentry_sdk, "init", _init)
    monkeypatch.setattr(anylogging.settings, "sentry_dsn", "https://k@sentry.invalid/1")
    logger = logging.getLogger("anystore.test.hook")
    monkeypatch.setattr(logger, "propagate", False)
    monkeypatch.setattr(logger, "level", logging.INFO)
    try:
        assert init_sentry() is True
        logger.info("fetching")
        logger.error("boom")
        assert not reported
    finally:
        sentry_init()
