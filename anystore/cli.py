import os
import sys
from types import TracebackType
from typing import Annotated, Any, Optional

import typer
from rich import print
from rich.console import Console
from structlog.stdlib import BoundLogger
from typer.exceptions import TyperException

from anystore import __version__
from anystore.io.handler import smart_open
from anystore.io.read import smart_read, smart_stream_csv
from anystore.io.write import Writer, smart_write
from anystore.logging import configure_logging, get_logger
from anystore.logic.io import stream
from anystore.settings import Settings
from anystore.store import get_store

log = get_logger(__name__)
settings = Settings()
cli = typer.Typer(no_args_is_help=True, pretty_exceptions_enable=settings.debug)
console = Console(stderr=True)

state = {"uri": settings.uri}


PASS_THROUGH = (typer.Exit, typer.Abort, TyperException)


class ErrorHandler:
    """Wrap a cli command: an exception is logged as an error (and reported to
    Sentry, if configured) and the command exits with code 1. With `DEBUG=1`
    the exception propagates unchanged. `typer.Exit`, `typer.Abort` and usage
    errors pass through, a closed output pipe (`| head`) ends the command
    quietly."""

    def __init__(self, logger: BoundLogger | None = None) -> None:
        self.log = logger or log

    def __enter__(self) -> Any:
        pass

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> bool:
        if not isinstance(exc, Exception) or isinstance(exc, PASS_THROUGH):
            return False
        if isinstance(exc, BrokenPipeError):
            _silence_stdout()
            return True
        if settings.debug:
            return False
        msg = f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__
        self.log.error(msg, exc_info=(type(exc), exc, tb))
        raise SystemExit(1) from None


def _silence_stdout() -> None:
    # python flushes stdout at exit, which would raise BrokenPipeError again
    try:
        devnull = os.open(os.devnull, os.O_WRONLY)
        os.dup2(devnull, sys.stdout.fileno())
    except (OSError, ValueError):  # no real stdout, e.g. typer's CliRunner
        pass


@cli.callback(invoke_without_command=True)
def cli_store(
    version: Annotated[Optional[bool], typer.Option(..., help="Show version")] = False,
    store: Annotated[
        Optional[str], typer.Option(..., help="Store base uri")
    ] = settings.uri,
):
    if version:
        print(__version__)
        raise typer.Exit()
    if store:
        state["uri"] = store
    configure_logging()


@cli.command("get")
def cli_get(
    key: str,
    o: Annotated[str, typer.Option("-o")] = "-",
):
    """
    Get content of a `key` from a store
    """
    with ErrorHandler():
        S = get_store(uri=state["uri"], serialization_mode="raw")
        value = S.get(key)
        smart_write(o, value, mode="wb")


@cli.command("put")
def cli_put(
    key: str,
    value: Annotated[
        Optional[str],
        typer.Argument(..., help="Use this value instead of reading `-i` uri"),
    ] = None,
    i: Annotated[str, typer.Option("-i")] = "-",
):
    """
    Put content for a `key` to a store
    """
    with ErrorHandler():
        S = get_store(uri=state["uri"])
        value = value or smart_read(i)
        S.put(key, value)


@cli.command("keys")
def cli_keys(
    o: Annotated[str, typer.Option("-o", help="Output uri")] = "-",
    glob: Annotated[Optional[str], typer.Option(..., help="Key glob")] = None,
    prefix: Annotated[Optional[str], typer.Option(..., help="Key prefix")] = None,
    exclude_prefix: Annotated[
        Optional[str], typer.Option(..., help="Exclude key prefix")
    ] = None,
    depth: Annotated[
        Optional[int],
        typer.Option(..., help="Max key path segments relative to prefix"),
    ] = None,
    info: Annotated[Optional[bool], typer.Option(..., help="Print metadata")] = False,
):
    """
    Iterate keys in given store
    """
    with ErrorHandler():
        S = get_store(uri=state["uri"])
        with smart_open(o, "wb") as out:
            for key in S.iterate_keys(
                prefix=prefix, exclude_prefix=exclude_prefix, glob=glob, depth=depth
            ):
                if info:
                    data = S.info(key)
                    line = (data.model_dump_json() + "\n").encode()
                else:
                    line = f"{key}\n".encode()
                out.write(line)


@cli.command("io")
def cli_io(
    i: Annotated[str, typer.Option("-i", help="Input uri")] = "-",
    o: Annotated[str, typer.Option("-o", help="Output uri")] = "-",
):
    """
    Generic i/o streaming wrapper which is wrapped around `fsspec`

    Example:
        anystore io -i ./data.csv -o s3://my_bucket/data.csv
    """
    with ErrorHandler():
        with smart_open(i) as reader:
            with smart_open(o, "wb") as writer:
                stream(reader, writer)


@cli.command("csv2json")
def cli_csv2json(
    i: Annotated[str, typer.Option("-i", help="Input uri")] = "-",
    o: Annotated[str, typer.Option("-o", help="Output uri")] = "-",
):
    """
    Generic i/o wrapper for streaming input csv data to json objects

    Example:
        cat data.csv | anystore csv2json
    """
    with ErrorHandler():
        with Writer(o) as w:
            for row in smart_stream_csv(i):
                w.write(row)


@cli.command("settings")
def cli_settings():
    """Show current runtime settings"""
    console.print(settings)
