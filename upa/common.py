import json
import os
from contextlib import contextmanager
from datetime import date
from decimal import Decimal
from pathlib import Path
from tempfile import NamedTemporaryFile


ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / ".data"
COMMANDS = ROOT / "commands"


def command(name):
    return (COMMANDS / name).read_text(encoding="utf-8").strip()


def json_default(value):
    if isinstance(value, (date, Decimal)):
        return str(value)
    raise TypeError(f"Nelze převést do JSON {type(value).__name__}")


def json_text(value):
    return json.dumps(value, default=json_default, indent=2, ensure_ascii=False) + "\n"


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(
        dir=path.parent, mode="w", encoding="utf-8", newline="\n", delete=False
    ) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(json_text(value))
            stream.close()
            temporary.replace(path)
        finally:
            stream.close()
            temporary.unlink(missing_ok=True)


def chunks(items, size):
    for offset in range(0, len(items), size):
        yield items[offset : offset + size]


@contextmanager
def writer_lock():
    """Keep simultaneous imports from publishing interleaved snapshots."""
    DATA.mkdir(parents=True, exist_ok=True)
    with (DATA / "writer.lock").open("a+b") as lock:
        lock.seek(0)
        try:
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            raise RuntimeError("Tento projekt právě zapisuje jiný proces") from error
        yield
