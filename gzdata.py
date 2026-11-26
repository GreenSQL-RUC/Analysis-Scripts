"""Run files that may be plain or gzipped.

Since GreenSQL 9c715fa (2026-11-25), a warm step-up run that finishes gzips its CSVs
and console.log (query_timing_<db>.csv.gz, ..., console.log.gz) so that no file is
over GitHub's 100 MB limit; run_order*.txt and summary.txt stay plain, and an
interrupted run is left uncompressed. Compare sessions and CloudLab runs go through
the same driver. Older runs are plain. The notebooks fetch both through these helpers:

* committed caches (cache/ws_cache, cache/slope_cache, cache/sqlstorm_cache) keep the
  .gz exactly as fetched, so they stay small; readers decompress in memory
  (unpack_all) or point pandas at the right file (resolve; pandas reads .csv.gz itself);
* git-ignored caches extracted from a tar (compare, cloudlab_compare, laptop2) are
  gunzipped in place right after extraction (gunzip_tree), so the code that reads
  them keeps using the plain names.

When a file is present both ways, the .gz wins: it is written only once a run has
finished, while a plain copy can be a partial pull of the same run.
"""
import gzip
from collections.abc import Mapping
from pathlib import Path

GZ = ".gz"


def plain_name(name):
    """'query_timing_x.csv.gz' -> 'query_timing_x.csv' (anything else unchanged)."""
    return name[:-len(GZ)] if name.endswith(GZ) else name


def _gz_sibling(p):
    return p.with_name(p.name + GZ)


def resolve(path):
    """The file to read for a plain path: <path>.gz if it exists, else <path>."""
    p = Path(path)
    if p.name.endswith(GZ):
        return p
    gz = _gz_sibling(p)
    return gz if gz.exists() else p


def exists(path):
    return resolve(path).exists()


def decode(name, data):
    """Bytes as stored -> plain bytes (gunzip when the name ends in .gz)."""
    return gzip.decompress(data) if name.endswith(GZ) else data


def read_bytes(path):
    p = resolve(path)
    return decode(p.name, p.read_bytes())


def read_text(path, encoding="utf-8", errors="replace"):
    return read_bytes(path).decode(encoding, errors)


class Blobs(Mapping):
    """Read-only {plain relpath: plain bytes}; a .gz is unpacked on first access, then kept."""

    def __init__(self, raw):
        self._raw = {}                                        # plain relpath -> (stored relpath, bytes)
        for rel in sorted(raw, key=lambda r: r.endswith(GZ)):   # plain first, its .gz twin overwrites
            self._raw[plain_name(rel)] = (rel, raw[rel])
        self._done = {}

    def __getitem__(self, key):
        if key not in self._done:
            rel, data = self._raw[key]
            self._done[key] = decode(rel, data)
        return self._done[key]

    def __iter__(self):
        return iter(self._raw)

    def __len__(self):
        return len(self._raw)

    def stored_name(self, key):
        return self._raw[key][0]


def unpack_all(blobs):
    """{relpath as stored: bytes} -> Blobs keyed by the plain relpath; a .gz beats its plain twin."""
    return Blobs(blobs)


def save(path, data):
    """Write the bytes as received and drop a stale copy in the other format."""
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(data)
    other = p.with_name(plain_name(p.name)) if p.name.endswith(GZ) else _gz_sibling(p)
    if other.exists():
        other.unlink()


def glob(folder, pattern, recursive=False):
    """Paths matching pattern or pattern.gz, one per plain name (.gz preferred), sorted by plain name."""
    folder = Path(folder)
    find = folder.rglob if recursive else folder.glob
    best = {}
    for p in list(find(pattern)) + list(find(pattern + GZ)):
        key = p.with_name(plain_name(p.name))
        if key not in best or p.name.endswith(GZ):
            best[key] = p
    return [best[k] for k in sorted(best)]


def gunzip_tree(root):
    """Replace every *.gz under root by its plain file (for git-ignored caches). Returns the count."""
    n = 0
    for gz in sorted(Path(root).rglob("*" + GZ)):
        gz.with_name(plain_name(gz.name)).write_bytes(gzip.decompress(gz.read_bytes()))
        gz.unlink()
        n += 1
    return n


def sftp_read(sftp, remote_path):
    """Read <remote_path>, or <remote_path>.gz when only that exists. Returns (name read, raw bytes)."""
    for rp in (remote_path, remote_path + GZ):
        try:
            with sftp.open(rp) as f:
                f.prefetch()
                return rp, f.read()
        except FileNotFoundError:
            continue
    raise FileNotFoundError(f"neither {remote_path} nor {remote_path}{GZ}")
