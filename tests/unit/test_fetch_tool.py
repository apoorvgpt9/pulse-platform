"""Unit tests for tools/fetch.py: checksum parsing and archive unpacking (the supply-chain gate)."""

from __future__ import annotations

import hashlib
import importlib.util
import io
import tarfile
from pathlib import Path
from types import ModuleType
from unittest import mock

import pytest

ROOT = Path(__file__).resolve().parents[2]


def _load() -> ModuleType:
    spec = importlib.util.spec_from_file_location("pulse_fetch", ROOT / "tools" / "fetch.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


fetch = _load()


class _Resp(io.BytesIO):
    def __enter__(self) -> _Resp:
        return self

    def __exit__(self, *a: object) -> None:
        self.close()


@pytest.mark.parametrize(
    "body",
    [
        "{hex}",
        "{hex}  artifact.tgz",
        "artifact.tgz: {gpg}",
        "aaaa  other.tgz\n{hex}  artifact.tgz\nbbbb  third.tgz",
    ],
)
def test_upstream_checksum_formats(tmp_path: Path, body: str) -> None:
    f = tmp_path / "artifact.tgz"
    f.write_bytes(b"pulse")
    digest = hashlib.sha256(b"pulse").hexdigest()
    gpg = " ".join(digest.upper()[i : i + 8] for i in range(0, len(digest), 8))
    text = body.format(hex=digest, gpg=gpg).encode()
    spec = {"upstream_checksum_url": "https://example.com/x.sha256"}
    with mock.patch.object(fetch.urllib.request, "urlopen", return_value=_Resp(text)):
        note = fetch._upstream_checksum(spec, f)
    assert note.startswith("matches upstream sha256")


def test_upstream_checksum_mismatch_is_fatal(tmp_path: Path) -> None:
    f = tmp_path / "artifact.tgz"
    f.write_bytes(b"pulse")
    spec = {"upstream_checksum_url": "https://example.com/x.sha256"}
    with (
        mock.patch.object(fetch.urllib.request, "urlopen", return_value=_Resp(b"00" * 32)),
        pytest.raises(SystemExit, match="mismatch"),
    ):
        fetch._upstream_checksum(spec, f)


def test_unpack_strips_single_top_level_directory(tmp_path: Path) -> None:
    archive = tmp_path / "a.tgz"
    with tarfile.open(archive, "w:gz") as tf:
        data = b"#!/bin/sh\necho hi\n"
        info = tarfile.TarInfo("tool-1.0/bin/tool")
        info.size = len(data)
        tf.addfile(info, io.BytesIO(data))
    dest = tmp_path / "out"
    fetch._unpack(archive, dest, "tgz", strip=1)
    assert (dest / "bin" / "tool").read_bytes().startswith(b"#!/bin/sh")
