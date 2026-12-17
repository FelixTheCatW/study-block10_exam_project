"""Тесты загрузки конфигов по имени из каталога configs/."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest

from src.config import CONFIG_DIR, ConfigError, load_config, load_repositories, resolve_config_path
from src.extract import GHARCHIVE_BASE_URL


def test_project_repositories_config_is_valid():
    assert (CONFIG_DIR / "repositories.json").is_file()
    data = load_config("repositories")
    entries = load_repositories("repositories")

    assert len(entries) == 14
    assert {topic for _repo, topic in entries} == {"ml", "transformers", "cnn", "diffusion"}
    assert ("huggingface/transformers", "transformers") in entries
    assert ("lllyasviel/ControlNet", "diffusion") in entries
    assert data["sparse_threshold"] == 50
    assert data["source"]["base_url"].startswith("https://huggingface.co/")
    window = data["source"]["window"]
    assert set(window) == {"start", "end"}  # окно задано в конфиге; конкретные даты — данные
    assert date.fromisoformat(window["start"]) <= date.fromisoformat(window["end"])
    assert data["source"]["hours"] is None  # null = все 24 часа


def test_gharchive_config_uses_original_url_and_matches_mirror():
    assert (CONFIG_DIR / "repositories_gharchive.json").is_file()
    data = load_config("repositories_gharchive")
    mirror = load_config("repositories")

    assert data["name"] == "repositories_gharchive"
    assert data["source"]["base_url"] == GHARCHIVE_BASE_URL  # https://data.gharchive.org/
    assert data["topics_mapping"] == mirror["topics_mapping"]
    assert data["source"]["window"] == mirror["source"]["window"]
    assert data["sparse_threshold"] == mirror["sparse_threshold"]
    assert len(load_repositories("repositories_gharchive")) == 14


def test_resolve_config_path_accepts_name_with_and_without_suffix():
    expected = CONFIG_DIR / "repositories.json"
    assert resolve_config_path("repositories") == expected
    assert resolve_config_path("repositories.json") == expected
    assert resolve_config_path("  repositories  ") == expected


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
