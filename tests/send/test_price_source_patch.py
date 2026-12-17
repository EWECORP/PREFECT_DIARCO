import hashlib
import importlib.util
import json
from pathlib import Path

import pytest

spec=importlib.util.spec_from_file_location("source_patch",Path(__file__).resolve().parents[2]/"scripts/apply_price_source_patch.py")
module=importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


@pytest.fixture
def bundle(tmp_path):
    project=tmp_path/"project";patch=tmp_path/"patch"
    (project/"scripts/send").mkdir(parents=True)
    (project/"flows").mkdir()
    (patch/"payload/scripts/send").mkdir(parents=True)
    (project/"scripts/send/refresh.py").write_bytes(b"old")
    (project/"flows/source.py").write_bytes(b"source")
    (project/".env").write_bytes(b"private")
    (patch/"payload/scripts/send/refresh.py").write_bytes(b"new")
    (patch/"payload/scripts/send/snapshot.py").write_bytes(b"snapshot")
    digest=lambda b:hashlib.sha256(b).hexdigest()
    manifest={"contract":"sgm-price-current-snapshot-v1","source_commit":"test",
              "required_files":{"flows/source.py":digest(b"source")},
              "base_files":{"scripts/send/refresh.py":digest(b"old")},
              "files":{"scripts/send/snapshot.py":digest(b"snapshot"),"scripts/send/refresh.py":digest(b"new")}}
    (patch/"patch_manifest.json").write_text(json.dumps(manifest))
    return project,patch,manifest


def test_source_patch_plan_does_not_change_project(bundle):
    project,patch,_=bundle
    assert module.apply_patch(project,patch)["status"]=="planned"
    assert (project/"scripts/send/refresh.py").read_bytes()==b"old"
    assert not (project/"scripts/send/snapshot.py").exists()


def test_source_patch_is_idempotent_and_preserves_env_and_flow(bundle):
    project,patch,_=bundle
    for _ in range(2):assert module.apply_patch(project,patch,apply=True)["status"]=="installed"
    assert (project/".env").read_bytes()==b"private"
    assert (project/"flows/source.py").read_bytes()==b"source"
    assert (project/"scripts/send/refresh.py").read_bytes()==b"new"
    assert (project/"ops-precios/price-source-patch.json").is_file()


def test_source_patch_checks_all_local_changes_before_first_update(bundle):
    project,patch,_=bundle
    (project/"scripts/send/refresh.py").write_bytes(b"another terminal")
    with pytest.raises(RuntimeError,match="cambios locales"):module.apply_patch(project,patch,apply=True)
    assert not (project/"scripts/send/snapshot.py").exists()


def test_source_patch_rejects_tampering_and_path_escape(bundle):
    project,patch,manifest=bundle
    (patch/"payload/scripts/send/snapshot.py").write_bytes(b"changed")
    with pytest.raises(RuntimeError,match="alterado"):module.apply_patch(project,patch,apply=True)
    manifest["files"]={"../outside.py":"anything"}
    (patch/"patch_manifest.json").write_text(json.dumps(manifest))
    with pytest.raises(ValueError,match="autorizado"):module.apply_patch(project,patch,apply=True)
