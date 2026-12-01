import orjson
import pytest
import typer
from typer.testing import CliRunner

from anystore import __version__
from anystore.cli import ErrorHandler, cli
from anystore.cli import settings as cli_settings
from anystore.io import smart_write

runner = CliRunner()


@pytest.mark.usefixtures("s3_bucket")
def test_cli(tmp_path, fixtures_path):
    res = runner.invoke(cli, "--help")
    assert res.exit_code == 0

    res = runner.invoke(cli, ["--store", str(tmp_path), "put", "foo", "bar"])
    assert res.exit_code == 0
    res = runner.invoke(cli, ["--store", str(tmp_path), "get", "foo"])
    assert res.exit_code == 0
    assert res.stdout == "bar"

    res = runner.invoke(cli, ["--store", str(tmp_path), "put", "test", "test"])
    res = runner.invoke(cli, ["--store", str(tmp_path), "keys"])
    assert res.exit_code == 0
    assert len(res.stdout.split()) == 2
    res = runner.invoke(cli, ["--store", str(tmp_path), "keys", "--prefix", "foo"])
    assert res.exit_code == 0
    assert len(res.stdout.split()) == 1

    res = runner.invoke(cli, ["--store", "s3://anystore", "put", "foo", "bar"])
    res = runner.invoke(cli, ["--store", "s3://anystore", "get", "foo"])
    assert res.exit_code == 0
    assert res.stdout == "bar"  # FIXME

    res = runner.invoke(cli, ["io", "-i", str(fixtures_path / "lorem.txt")])
    assert res.exit_code == 0
    assert res.stdout.startswith("Lorem ")

    res = runner.invoke(cli, "--version")
    assert res.exit_code == 0
    assert res.stdout.strip() == __version__

    smart_write(tmp_path / "data.csv", "foo,bar\na,b", mode="w")
    res = runner.invoke(cli, ["csv2json", "-i", str(tmp_path / "data.csv")])
    assert res.exit_code == 0
    data = orjson.loads(res.stdout.strip())
    assert data == {"foo": "a", "bar": "b"}


def _app(exc: BaseException) -> typer.Typer:
    app = typer.Typer()

    @app.command()
    def main():
        with ErrorHandler(logger=_log):  # type: ignore[arg-type]
            raise exc

    return app


class _Log:
    def __init__(self) -> None:
        self.errors: list[str] = []

    def error(self, msg: str, **_) -> None:
        self.errors.append(msg)


_log = _Log()


def test_cli_error_handler(monkeypatch):
    # debug: the original exception propagates
    monkeypatch.setattr(cli_settings, "debug", True)
    exc = ValueError("boom")
    res = runner.invoke(_app(exc))
    assert res.exit_code == 1
    assert res.exception is exc

    # otherwise: logged, exit code 1
    monkeypatch.setattr(cli_settings, "debug", False)
    _log.errors.clear()
    res = runner.invoke(_app(ValueError("boom")))
    assert res.exit_code == 1
    assert isinstance(res.exception, SystemExit)
    assert _log.errors == ["ValueError: boom"]

    # `typer.Exit` keeps its exit code, in and out of debug mode
    for debug in (True, False):
        monkeypatch.setattr(cli_settings, "debug", debug)
        res = runner.invoke(_app(typer.Exit(3)))
        assert res.exit_code == 3

    # `| head` closing the pipe is not an error
    res = runner.invoke(_app(BrokenPipeError()))
    assert res.exit_code == 0
