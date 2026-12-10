import hashlib
import json
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from http.client import IncompleteRead
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from .common import DATA, ROOT, write_json


MANIFEST = DATA / "manifest.json"
CATALOG = ROOT / "sources.json"


@dataclass(frozen=True)
class Source:
    path: Path
    sha256: str
    url: str | None = None
    downloaded_at: str | None = None
    last_modified: str | None = None

    def evidence(self):
        return {
            "name": self.path.name,
            "url": self.url,
            "sha256": self.sha256,
            "bytes": self.path.stat().st_size,
            "downloaded_at": self.downloaded_at,
            "last_modified": self.last_modified,
        }


def read_json(path):
    with path.open(encoding="utf-8-sig") as stream:
        return json.load(stream)


def local_source(path):
    with path.open("rb") as stream:
        return Source(path, hashlib.file_digest(stream, "sha256").hexdigest())


def download(definition):
    url = definition["url"]
    request = Request(url, headers={"User-Agent": "Mozilla/5.0 (UPA open data project)"})
    for attempt in range(3):
        temporary = None
        try:
            with urlopen(request, timeout=60) as response:
                digest = hashlib.sha256()
                length = 0
                with NamedTemporaryFile(dir=DATA, delete=False) as output:
                    temporary = Path(output.name)
                    for block in iter(lambda: response.read(1024 * 1024), b""):
                        digest.update(block)
                        length += len(block)
                        output.write(block)
                expected_length = response.headers.get("Content-Length")
                if not length or (expected_length is not None and length != int(expected_length)):
                    raise OSError("Neúplná distribuce")
                sha256 = digest.hexdigest()
                destination = DATA / "files" / sha256 / definition["name"]
                destination.parent.mkdir(parents=True, exist_ok=True)
                temporary.replace(destination)
                return Source(
                    destination,
                    sha256,
                    url,
                    datetime.now(timezone.utc).isoformat(timespec="seconds"),
                    response.headers.get("Last-Modified"),
                )
        except (OSError, IncompleteRead) as error:
            permanent = isinstance(error, HTTPError) and 400 <= error.code < 500 and error.code != 429
            if permanent or attempt == 2:
                raise RuntimeError(f"Stažení distribuce {url} selhalo ({error})") from error
            time.sleep(2**attempt)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)


def fetch(refresh=False):
    DATA.mkdir(parents=True, exist_ok=True)
    catalog = read_json(CATALOG)
    current = read_json(MANIFEST) if MANIFEST.is_file() else {}
    manifest = {}
    for dataset, definition in catalog.items():
        sources = []
        previous = {entry["url"]: entry for entry in current.get(dataset, [])}
        for file in definition["files"]:
            saved = previous.get(file["url"])
            if not refresh and saved and (DATA / saved["path"]).is_file():
                entry = saved
            else:
                source = download(file)
                entry = source.evidence() | {"path": source.path.relative_to(DATA).as_posix()}
                print(f"Staženo {source.path.name} ({entry['bytes']:,} B)", flush=True)
            sources.append(entry)
        manifest[dataset] = sources
    write_json(MANIFEST, manifest)
    return {dataset: len(entries) for dataset, entries in manifest.items()}


def inputs(dataset, paths=()):
    if paths:
        if dataset != "influx" and len(paths) != 1:
            raise ValueError(f"{dataset} přijímá právě jeden soubor")
        return [local_source(path) for path in paths]
    if not MANIFEST.is_file():
        raise ValueError("Chybí zdrojové soubory. Použijte příkaz fetch")
    sources = []
    for entry in read_json(MANIFEST)[dataset]:
        path = DATA / entry["path"]
        if not path.is_file() or local_source(path).sha256 != entry["sha256"]:
            raise ValueError(f"Chybí nebo byl změněn soubor {path.name}. Použijte fetch --refresh")
        sources.append(
            Source(path, entry["sha256"], entry["url"], entry["downloaded_at"], entry["last_modified"])
        )
    return sources
