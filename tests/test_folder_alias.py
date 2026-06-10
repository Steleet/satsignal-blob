"""Additive folder/proof vocabulary alias — compat + conflict tests.

Per coordinator policy:
  * legacy `--matter` / `matter_slug=` keep working byte-identically
  * the new `--folder` / `folder_slug=` surface works
  * `--matter` is no longer hard-required: EITHER `--folder` OR
    `--matter` satisfies it (fail only if NEITHER)
  * conflict rule: both supplied, different non-empty -> fail loudly
  * WIRE-TOKEN POLICY (0046): the HTTP body sends canonical
    `folder_slug` ONLY — `matter_slug` never goes on the wire (the
    legacy kwarg folds into the canonical key before the call)
  * proof.json ADDS folder_slug/proof_id/proof_url alongside legacy
  * CLI JSON output ADDS new keys alongside legacy
No on-chain / live calls (transport mocked).
"""
from __future__ import annotations

import json

import pytest

from satsignal_blob import cli as cli_mod
from satsignal_blob._api import SatsignalApi, resolve_folder_alias
from satsignal_blob.anchor import anchor_object
from satsignal_blob.proof import build_proof_record

from .conftest import make_canned_transport


def _write(fs, path, data: bytes):
    with fs.open(path, "wb") as f:
        f.write(data)


# ───────────────────── resolve_folder_alias core ─────────────────────

def test_resolve_neither():
    assert resolve_folder_alias(None, None) is None
    assert resolve_folder_alias("", "") is None


def test_resolve_legacy_only_unchanged():
    assert resolve_folder_alias(None, "case-x") == "case-x"
    assert resolve_folder_alias("", "case-x") == "case-x"


def test_resolve_new_only():
    assert resolve_folder_alias("inbox", None) == "inbox"


def test_resolve_both_equal_ok():
    assert resolve_folder_alias("inbox", "inbox") == "inbox"


def test_resolve_both_differ_raises():
    with pytest.raises(ValueError) as ei:
        resolve_folder_alias("fA", "mB")
    m = str(ei.value)
    assert "aliases" in m and "must not be set to different" in m
    assert "use folder" in m


# ───────────────────── api wire body ─────────────────────

def test_anchor_standard_legacy_kwarg_wire_body():
    cap: list = []
    api = SatsignalApi(
        api_base="https://app.satsignal.cloud", api_key="sk",
        transport=make_canned_transport(capture=cap),
    )
    res = api.anchor_standard(matter_slug="legacy", sha256_hex="a" * 64)
    body = cap[0]["body"]
    # WIRE (0046): canonical key only; the legacy kwarg folds into it
    # before the network call — matter_slug never goes on the wire.
    assert body["folder_slug"] == "legacy"
    assert "matter_slug" not in body
    assert res.matter_slug == "test-matter"
    assert res.folder_slug == res.matter_slug  # read alias


def test_anchor_standard_new_kwarg_sends_canonical():
    cap: list = []
    api = SatsignalApi(
        api_base="https://app.satsignal.cloud", api_key="sk",
        transport=make_canned_transport(capture=cap),
    )
    api.anchor_standard(folder_slug="newf", sha256_hex="a" * 64)
    body = cap[0]["body"]
    assert body["folder_slug"] == "newf"
    assert "matter_slug" not in body


def test_anchor_standard_conflict_raises():
    api = SatsignalApi(
        api_base="https://app.satsignal.cloud", api_key="sk",
        transport=make_canned_transport(),
    )
    with pytest.raises(ValueError):
        api.anchor_standard(folder_slug="f", matter_slug="m",
                            sha256_hex="a" * 64)


def test_anchor_standard_reads_new_response_keys():
    api = SatsignalApi(
        api_base="https://app.satsignal.cloud", api_key="sk",
        transport=make_canned_transport(anchor_response={
            "proof_id": "p1", "txid": "0" * 64, "mode": "standard",
            "folder_slug": "ff", "proof_url": "https://new",
            "bundle_id": "OLD", "matter_slug": "OLDM",
            "receipt_url": "https://old", "bundle_url": None,
        }),
    )
    res = api.anchor_standard(folder_slug="ff", sha256_hex="a" * 64)
    assert res.bundle_id == "p1"
    assert res.matter_slug == "ff"
    assert res.receipt_url == "https://new"


# ───────────────────── anchor_object / proof.json ─────────────────────

def test_anchor_object_legacy_matter_slug_unchanged(memfs):
    cap: list = []
    api = SatsignalApi(
        api_base="https://app.satsignal.cloud", api_key="sk",
        transport=make_canned_transport(capture=cap),
    )
    _write(memfs, "/b/c.pdf", b"abc")
    out = anchor_object("memory:///b/c.pdf", api_key="sk",
                        matter_slug="legacy-m", api=api,
                        fs=memfs, path="/b/c.pdf")
    assert out.status == "anchored"
    # legacy kwarg accepted, canonical key on the wire
    assert cap[0]["body"]["folder_slug"] == "legacy-m"
    assert "matter_slug" not in cap[0]["body"]
    # proof.json carries BOTH keys
    proof = json.loads(memfs.cat("/b/c.pdf.proof.json"))
    assert proof["matter_slug"] == proof["folder_slug"]
    assert proof["bundle_id"] == proof["proof_id"]
    assert proof["receipt_url"] == proof["proof_url"]


def test_anchor_object_new_folder_slug(memfs):
    cap: list = []
    api = SatsignalApi(
        api_base="https://app.satsignal.cloud", api_key="sk",
        transport=make_canned_transport(capture=cap),
    )
    _write(memfs, "/b/c.pdf", b"abc")
    out = anchor_object("memory:///b/c.pdf", api_key="sk",
                        folder_slug="newf", api=api,
                        fs=memfs, path="/b/c.pdf")
    assert out.status == "anchored"
    assert cap[0]["body"]["folder_slug"] == "newf"


def test_anchor_object_conflict_fails_before_network(memfs):
    cap: list = []
    api = SatsignalApi(
        api_base="https://app.satsignal.cloud", api_key="sk",
        transport=make_canned_transport(capture=cap),
    )
    _write(memfs, "/b/c.pdf", b"abc")
    with pytest.raises(ValueError):
        anchor_object("memory:///b/c.pdf", api_key="sk",
                      folder_slug="f", matter_slug="m", api=api,
                      fs=memfs, path="/b/c.pdf")
    assert cap == []  # never hit the network


def test_proof_record_additive_superset():
    rec = build_proof_record(
        object_uri="s3://b/x.pdf", object_name="x.pdf",
        sha256_hex="ab" * 32, file_size=1, bundle_id="bid",
        txid="0" * 64, receipt_url="https://r", bundle_url=None,
        matter_slug="mm", sidecar_mbnt_name="x.pdf.mbnt",
        duplicate=False, dry_run=False,
        anchored_at_utc="2026-05-19T00:00:00Z",
    )
    # legacy keys preserved byte-identically
    assert rec["matter_slug"] == "mm"
    assert rec["bundle_id"] == "bid"
    assert rec["receipt_url"] == "https://r"
    # new aliases added alongside, mirroring 1:1
    assert rec["folder_slug"] == "mm"
    assert rec["proof_id"] == "bid"
    assert rec["proof_url"] == "https://r"


# ───────────────────── CLI either-of + conflict + json ─────────────────────

def _run(capsys, argv):
    rc = cli_mod.main(argv)
    out = capsys.readouterr()
    return rc, out


def test_cli_legacy_matter_still_works(memfs, monkeypatch, capsys):
    import fsspec
    fs = fsspec.filesystem("memory")
    fs.store.clear()
    fs.pseudo_dirs.clear()
    _write(fs, "/bkt/d.txt", b"hello")
    monkeypatch.setenv("SATSIGNAL_API_KEY", "sk_test")
    rc, out = _run(
        capsys,
        ["anchor", "memory:///bkt/d.txt", "--matter", "m",
         "--dry-run", "--json"],
    )
    assert rc == 0
    line = json.loads(out.out.strip().splitlines()[0])
    assert line["status"] == "anchored"
    fs.store.clear()
    fs.pseudo_dirs.clear()


def test_cli_new_folder_works(monkeypatch, capsys):
    import fsspec
    fs = fsspec.filesystem("memory")
    fs.store.clear()
    fs.pseudo_dirs.clear()
    _write(fs, "/bkt/d.txt", b"hello")
    monkeypatch.setenv("SATSIGNAL_API_KEY", "sk_test")
    rc, out = _run(
        capsys,
        ["anchor", "memory:///bkt/d.txt", "--folder", "f",
         "--dry-run", "--json"],
    )
    assert rc == 0
    fs.store.clear()
    fs.pseudo_dirs.clear()


def test_cli_neither_folder_nor_matter_exits_2(monkeypatch, capsys):
    monkeypatch.setenv("SATSIGNAL_API_KEY", "sk_test")
    rc, out = _run(capsys, ["anchor", "memory:///bkt/", "--dry-run"])
    assert rc == 2
    assert "folder is required" in out.err


def test_cli_conflict_exits_2(monkeypatch, capsys):
    monkeypatch.setenv("SATSIGNAL_API_KEY", "sk_test")
    rc, out = _run(
        capsys,
        ["anchor", "memory:///bkt/", "--folder", "A",
         "--matter", "B", "--dry-run"],
    )
    assert rc == 2
    assert "aliases" in out.err


def test_cli_json_has_both_key_sets(monkeypatch, capsys):
    import fsspec
    from satsignal_blob import anchor as anchor_mod
    fs = fsspec.filesystem("memory")
    fs.store.clear()
    fs.pseudo_dirs.clear()
    _write(fs, "/bkt/d.txt", b"hello")
    cap: list = []
    api = SatsignalApi(
        api_base="https://app.satsignal.cloud", api_key="sk_test",
        transport=make_canned_transport(capture=cap),
    )
    orig = anchor_mod.anchor_prefix

    def patched(*a, **k):
        k.setdefault("api", api)
        return orig(*a, **k)

    monkeypatch.setattr(cli_mod, "anchor_prefix", patched)
    monkeypatch.setenv("SATSIGNAL_API_KEY", "sk_test")
    rc, out = _run(
        capsys,
        ["anchor", "memory:///bkt/d.txt", "--folder", "f", "--json"],
    )
    assert rc == 0
    line = json.loads(out.out.strip().splitlines()[0])
    # legacy + new keys both present
    assert "bundle_id" in line and "proof_id" in line
    assert "receipt_url" in line and "proof_url" in line
    assert line["bundle_id"] == line["proof_id"]
    # wire sends canonical folder_slug only (0046)
    assert cap[0]["body"]["folder_slug"] == "f"
    assert "matter_slug" not in cap[0]["body"]
    fs.store.clear()
    fs.pseudo_dirs.clear()
