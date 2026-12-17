"""Тесты загрузки конфигов по имени из каталога configs/."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest

from src.config import CONFIG_DIR, ConfigError, load_config, load_repositories, resolve_config_path
from src.extract import GHARCHIVE_BASE_URL


def test_pipeline_config_is_valid():
    data = load_config("pipeline_config")
    entries = load_repositories("pipeline_config")

    assert len(entries) == 26
    assert {topic for _repo, topic in entries} == {"ml", "transformers", "cnn", "diffusion"}
    assert ("huggingface/transformers", "transformers") in entries
    assert ("pytorch/pytorch", "ml") in entries
    assert ("lllyasviel/ControlNet", "diffusion") in entries
    assert data["sparse_threshold"] == 50
    assert data["source"]["base_url"] == GHARCHIVE_BASE_URL  # https://data.gharchive.org/
    window = data["source"]["window"]
    assert set(window) == {"start", "end"}
    assert date.fromisoformat(window["start"]) <= date.fromisoformat(window["end"])
    assert data["source"]["hours"] is None  # null = все 24 часа
    assert len(data["allowed_event_types"]) == 14
    assert set(data["quality_thresholds"]) == {
        "max_rejected_ratio",
        "max_null_ratio_required",
        "max_large_payload_ratio",
    }
    assert set(data["paths"]) == {"raw", "clean", "rejected", "silver", "gold", "reports", "state"}


def test_resolve_config_path_accepts_name_with_and_without_suffix():
    expected = CONFIG_DIR / "pipeline_config.json"
    assert resolve_config_path("pipeline_config") == expected
    assert resolve_config_path("pipeline_config.json") == expected
    assert resolve_config_path("  pipeline_config  ") == expected


def test_resolve_config_path_in_custom_dir(tmp_path):
    cfg = tmp_path / "demo.json"
    cfg.write_text('{"topics_mapping": {"owner/alpha": "ml"}}', encoding="utf-8")
    assert resolve_config_path("demo", tmp_path) == cfg
    assert resolve_config_path(str(cfg)) == cfg


@pytest.mark.parametrize("name", ["", "   ", "no-such-config", None])
def test_missing_or_empty_config_name_raises(name):
    with pytest.raises(ConfigError):
        resolve_config_path(name)


def _write(tmp_path: Path, name: str, payload: str) -> Path:
    path = tmp_path / f"{name}.json"
    path.write_text(payload, encoding="utf-8")
    return path


def test_invalid_json_raises(tmp_path):
    _write(tmp_path, "broken", "{not json")
    with pytest.raises(ConfigError, match="Некорректный JSON"):
        load_config("broken", tmp_path)


def test_non_object_json_raises(tmp_path):
    _write(tmp_path, "list", "[1, 2, 3]")
    with pytest.raises(ConfigError, match="JSON-объектом"):
        load_config("list", tmp_path)


def test_missing_topics_mapping_raises(tmp_path):
    _write(tmp_path, "empty", "{}")
    with pytest.raises(ConfigError, match="topics_mapping"):
        load_repositories("empty", tmp_path)


@pytest.mark.parametrize(
    "mapping",
    [
        {"not-a-repo": "ml"},
        {"owner/repo": ""},
        {"owner/repo": 3},
        {"owner/alpha": "ml", "Owner/Alpha": "ml"},
    ],
)
def test_invalid_topics_mapping_raises(tmp_path, mapping):
    _write(tmp_path, "bad", json.dumps({"topics_mapping": mapping}))
    with pytest.raises(ConfigError):
        load_repositories("bad", tmp_path)
