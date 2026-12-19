"""Загрузка конфигов проекта из каталога ``configs/`` по имени.

Имя конфига — имя файла без каталога и расширения: ``"repositories"`` →
``configs/repositories.json``. Допускается и полное имя файла. Каталог можно подменить
параметром ``config_dir`` (нужно тестам).
"""

from __future__ import annotations

import json
import re
from pathlib import Path

__all__ = [
    "CONFIG_DIR",
    "ConfigError",
    "load_config",
    "load_repositories",
    "repo_slug",
    "resolve_config_path",
]

CONFIG_DIR = Path(__file__).resolve().parents[1] / "configs"
_REPO_RE = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")


class ConfigError(ValueError):
    """Конфиг не найден или не соответствует ожидаемой структуре."""


def resolve_config_path(name: str, config_dir: Path | str | None = None) -> Path:
    """Найти файл конфига по имени (без расширения, с ``.json`` или абсолютному пути)."""
    if not isinstance(name, str) or not name.strip():
        raise ConfigError("Имя конфига должно быть непустой строкой")
    base = Path(config_dir) if config_dir is not None else CONFIG_DIR
    candidate = Path(name.strip())
    if not candidate.is_absolute():
        candidate = base / candidate
    if candidate.suffix == "":
        candidate = candidate.with_name(candidate.name + ".json")
    if not candidate.is_file():
        raise ConfigError(f"Конфиг {name!r} не найден: {candidate}")
    return candidate


def load_config(name: str, config_dir: Path | str | None = None) -> dict:
    """Прочитать JSON-конфиг целиком."""
    path = resolve_config_path(name, config_dir)
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ConfigError(f"Некорректный JSON в {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise ConfigError(f"Конфиг {path} должен быть JSON-объектом")
    return data


def repo_slug(repo: str) -> str:
    """Имя каталога для репозитория: owner/name → owner__name в нижнем регистре."""
    return repo.strip().lower().replace("/", "__")


def load_repositories(name: str, config_dir: Path | str | None = None) -> list[tuple[str, str]]:
    """Репозитории для анализа из ``topics_mapping``: ``[(repo, topic), ...]`` в порядке файла."""
    data = load_config(name, config_dir)
    mapping = data.get("topics_mapping")
    if not isinstance(mapping, dict) or not mapping:
        raise ConfigError("В конфиге нет непустого объекта topics_mapping")

    entries: list[tuple[str, str]] = []
    seen: set[str] = set()
    for repo, topic in mapping.items():
        if not isinstance(repo, str) or not _REPO_RE.fullmatch(repo.strip()):
            raise ConfigError(f"Некорректное имя репозитория в topics_mapping: {repo!r}")
        if not isinstance(topic, str) or not topic.strip():
            raise ConfigError(f"Пустая тема для репозитория {repo!r}")
        key = repo.strip().lower()
        if key in seen:
            raise ConfigError(f"Дубликат репозитория (без учёта регистра): {repo!r}")
        seen.add(key)
        entries.append((repo.strip(), topic.strip()))
    return entries
