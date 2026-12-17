"""Тесты GHArchiveDownloader: локальный HTTP-сервер, поведение, замеры времени."""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import threading
import time
from datetime import date
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from src.config import ConfigError
from src.extract import (
    DEFAULT_BASE_URL,
    GHARCHIVE_BASE_URL,
    GHArchiveDownloader,
    SourceError,
    download_from_config,
    main,
)

# --------------------------------------------------------------------------- данные


def event(
    event_id: str,
    *,
    repo: str = "owner/alpha",
    login: str = "alice",
    etype: str = "PushEvent",
    created_at: str = "2025-06-03T10:05:00Z",
) -> dict:
    return {
        "id": event_id,
        "type": etype,
        "created_at": created_at,
        "actor": {"id": 1, "login": login},
        "repo": {"id": 2, "name": repo},
        "payload": {"size": 1} if etype == "PushEvent" else {},
    }


def write_hour(root: Path, name: str, events: list[dict], *, extra_lines: list[str] | None = None) -> bytes:
    """Создать синтетический часовой архив в формате GH Archive; вернуть его байты."""
    payload = b"".join((json.dumps(e) + "\n").encode() for e in events)
    for line in extra_lines or []:
        payload += (line + "\n").encode()
    path = root / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(gzip.compress(payload))
    return path.read_bytes()


# --------------------------------------------------------------------- HTTP-сервер


def _make_server(root: Path, fail_first: set[str] | None = None):
    """Поднять локальный HTTP-сервер над ``root``; вернуть (сервер, base_url, лог запросов)."""
    requests_log: list[str] = []
    flaky = set(fail_first or ())
    broken: set[str] = set()

    class Handler(SimpleHTTPRequestHandler):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, directory=str(root), **kwargs)

        def log_message(self, format, *args):
            pass

        def do_GET(self):
            requests_log.append(self.path)
            if self.path in flaky and self.path not in broken:
                broken.add(self.path)
                self.send_error(503, "simulated transient error")
                return
            super().do_GET()

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, f"http://127.0.0.1:{server.server_address[1]}/", requests_log


@pytest.fixture()
def server_pool(tmp_path):
    """Фабрика серверов: возвращает (start(root=None, fail_first=None) -> (base_url, log))."""
    root_default = tmp_path / "serve"
    root_default.mkdir()
    servers: list[ThreadingHTTPServer] = []

    def start(root: Path | None = None, fail_first: set[str] | None = None):
        server, base_url, log = _make_server(Path(root or root_default), fail_first)
        servers.append(server)
        return base_url, log

    yield root_default, start
    for server in servers:
        server.shutdown()
        server.server_close()


def _ids_in_gz(path: Path) -> list[str]:
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        return [json.loads(line)["id"] for line in fh]


# ---------------------------------------------------------------- основные сценарии


def test_download_repo_saves_raw_and_filters_events(tmp_path, server_pool):
    root, start = server_pool
    samples = {
        "2025-06-03-10.json.gz": [
            event("e1"),
            event("e2", repo="Owner/Alpha"),  # регистр repo.name не важен
            event("e3", repo="other/beta"),
        ],
        "2025-06-03-11.json.gz": [
            event("e4"),
            event("e5", repo="other/beta"),
            event("e6", repo="other/beta", login="bob"),
        ],
        "2025-06-04-10.json.gz": [
            event("e7", created_at="2025-06-04T10:00:01Z"),
            event("e8", repo="owner/alpha", created_at="2025-06-04T10:10:00Z"),
            event("e9", repo="owner/alpha", created_at="2025-06-04T10:59:59Z"),
        ],
        "2025-06-04-11.json.gz": [
            event("e10", repo="other/beta", created_at="2025-06-04T11:00:00Z"),
        ],
    }
    served = {name: write_hour(root, name, events) for name, events in samples.items()}
    base_url, _log = start()
    raw_dir = tmp_path / "raw"

    downloader = GHArchiveDownloader(
        "Owner/Alpha",
        "2025-06-03",
        "2025-06-04",
        base_url=base_url,
        raw_dir=raw_dir,
        hours=(10, 11),
    )
    result = downloader.run()

    # 1. RAW: файлы лежат по data/raw/YYYY-MM-DD/H.json.gz и побайтно равны источнику
    assert result.files_total == 4
    assert result.files_downloaded == 4
    assert result.bytes_downloaded == sum(len(blob) for blob in served.values())
    assert result.rows_total == 10
    assert result.rows_matched == 6  # e1, e2, e4, e7, e8, e9
    for name, blob in served.items():
        day, hour = name[:10], int(name[11 : -len(".json.gz")])
        raw_path = raw_dir / day / f"{hour}.json.gz"
        assert raw_path.read_bytes() == blob
        entry = result.files[next(i for i, f in enumerate(result.files) if f.name == name)]
        assert entry.sha256 == hashlib.sha256(blob).hexdigest()
        assert entry.path == raw_path

    # 2. Подвыборка цели: только совпавшие события, исходные строки не изменены
    target_file = raw_dir / "targets" / "owner__alpha" / "2025-06-03" / "10.events.jsonl.gz"
    assert target_file.exists()
    assert _ids_in_gz(target_file) == ["e1", "e2"]
    assert _ids_in_gz(raw_dir / "targets" / "owner__alpha" / "2025-06-03" / "11.events.jsonl.gz") == ["e4"]
    assert _ids_in_gz(raw_dir / "targets" / "owner__alpha" / "2025-06-04" / "10.events.jsonl.gz") == [
        "e7",
        "e8",
        "e9",
    ]
    # файл без совпадений не создаётся
    assert not (raw_dir / "targets" / "owner__alpha" / "2025-06-04" / "11.events.jsonl.gz").exists()
    assert result.files[-1].target_path is None

    # 3. Манифест: sha256, размеры, строки, ключ цели
    manifest = json.loads((raw_dir / "raw_manifest.json").read_text(encoding="utf-8"))
    entry = manifest["files"]["2025-06-03-10.json.gz"]
    assert entry["sha256"] == hashlib.sha256(served["2025-06-03-10.json.gz"]).hexdigest()
    assert entry["bytes"] == len(served["2025-06-03-10.json.gz"])
    assert entry["rows_total"] == 3
    assert entry["targets"]["repo:owner/alpha"]["rows_matched"] == 2
    assert entry["targets"]["repo:owner/alpha"]["path"].endswith("10.events.jsonl.gz")

    # 4. Замер времени: метод вернул elapsed_s > 0 и реально уложился в разумный бюджет
    print(
        f"\n[repo] файлов={result.files_total}, МБ={result.bytes_downloaded / 1e6:.4f}, "
        f"строк={result.rows_total}, совпадений={result.rows_matched}, "
        f"elapsed_s={result.elapsed_s:.4f}"
    )
    assert result.elapsed_s > 0
    assert result.elapsed_s < 5.0


def test_second_run_is_noop_and_does_not_hit_http(tmp_path, server_pool):
    root, start = server_pool
    write_hour(root, "2025-06-03-10.json.gz", [event("e1"), event("e2", repo="other/beta")])
    base_url, log = start()
    raw_dir = tmp_path / "raw"
    downloader = GHArchiveDownloader(
        "owner/alpha",
        date(2025, 6, 3),
        date(2025, 6, 3),
        base_url=base_url,
        raw_dir=raw_dir,
        hours=(10,),
    )

    wall_start = time.perf_counter()
    first = downloader.run()
    first_wall = time.perf_counter() - wall_start
    assert len(log) == 1

    second = downloader.run()

    # никаких новых HTTP-запросов, ничего не скачано, результаты те же
    assert len(log) == 1
    assert second.files_downloaded == 0
    assert second.bytes_downloaded == 0
    assert second.rows_total == first.rows_total == 2
    assert second.rows_matched == first.rows_matched == 1
    assert second.files[0].status == "noop"

    print(
        f"\n[noop] первый запуск: elapsed_s={first.elapsed_s:.4f} (wall {first_wall:.4f}), "
        f"скачано {first.bytes_downloaded} Б; повторный: elapsed_s={second.elapsed_s:.4f}, HTTP-запросов 0"
    )
    assert first.elapsed_s > 0 and second.elapsed_s > 0
    assert second.elapsed_s <= first.elapsed_s + 0.05


def test_user_target_filters_by_actor_login(tmp_path, server_pool):
    root, start = server_pool
    write_hour(
        root,
        "2025-06-03-10.json.gz",
        [
            event("e1", login="Alice"),
            event("e2", login="bob"),
            event("e3", login="alice", repo="other/beta"),
        ],
    )
    base_url, _log = start()
    raw_dir = tmp_path / "raw"

    result = GHArchiveDownloader(
        "@alice",
        "2025-06-03",
        "2025-06-03",
        base_url=base_url,
        raw_dir=raw_dir,
        hours=(10,),
    ).run()

    assert result.target_kind == "user"
    assert result.target == "alice"
    assert result.rows_total == 3
    assert result.rows_matched == 2
    out = raw_dir / "targets" / "alice" / "2025-06-03" / "10.events.jsonl.gz"
    assert _ids_in_gz(out) == ["e1", "e3"]


def test_malformed_lines_are_counted_but_not_matched(tmp_path, server_pool):
    root, start = server_pool
    write_hour(
        root,
        "2025-06-03-10.json.gz",
        [event("e1")],
        extra_lines=["not a json", "{broken"],
    )
    base_url, _log = start()
    raw_dir = tmp_path / "raw"

    result = GHArchiveDownloader(
        "owner/alpha", "2025-06-03", "2025-06-03", base_url=base_url, raw_dir=raw_dir, hours=(10,)
    ).run()

    assert result.rows_total == 3
    assert result.rows_matched == 1
    assert _ids_in_gz(raw_dir / "targets" / "owner__alpha" / "2025-06-03" / "10.events.jsonl.gz") == ["e1"]


# ----------------------------------------------------------------- ошибки и ретраи


def test_missing_hour_raises_source_error_and_cleans_part(tmp_path, server_pool):
    _root, start = server_pool
    base_url, _log = start()  # сервер пуст: файла нет -> 404
    raw_dir = tmp_path / "raw"

    downloader = GHArchiveDownloader(
        "owner/alpha", "2025-06-03", "2025-06-03", base_url=base_url, raw_dir=raw_dir, hours=(10,), retries=1
    )
    with pytest.raises(SourceError, match="404"):
        downloader.run()

    assert not (raw_dir / "2025-06-03" / "10.json.gz").exists()
    assert not list(raw_dir.rglob("*.part"))


def test_transient_http_error_is_retried(tmp_path, server_pool):
    root, start = server_pool
    write_hour(root, "2025-06-03-10.json.gz", [event("e1")])
    base_url, log = start(fail_first={"/2025-06-03-10.json.gz"})
    raw_dir = tmp_path / "raw"

    result = GHArchiveDownloader(
        "owner/alpha",
        "2025-06-03",
        "2025-06-03",
        base_url=base_url,
        raw_dir=raw_dir,
        hours=(10,),
        retries=3,
        retry_delay=0.01,
    ).run()

    assert result.files_downloaded == 1
    assert len(log) == 2  # первый запрос 503, второй успешный
    assert result.rows_matched == 1


@pytest.mark.parametrize(
    "target", ["", "   ", "a/b/c", "owner/", "/name", "bad user", "user@name", "repo/name with space"]
)
def test_invalid_target_raises_value_error(target):
    with pytest.raises(ValueError):
        GHArchiveDownloader(target, "2025-06-03", "2025-06-03")


@pytest.mark.parametrize(
    "start,end",
    [("2025-06-04", "2025-06-03"), ("03.06.2025", "2025-06-04"), ("2025-02-30", "2025-03-01")],
)
def test_invalid_date_range_raises_value_error(start, end):
    with pytest.raises(ValueError):
        GHArchiveDownloader("owner/alpha", start, end)


@pytest.mark.parametrize("hours", [(24,), (-1,), (0, 25), ()])
def test_invalid_hours_raise_value_error(hours):
    with pytest.raises(ValueError):
        GHArchiveDownloader("owner/alpha", "2025-06-03", "2025-06-03", hours=hours)


def test_empty_base_url_raises_value_error():
    with pytest.raises(ValueError):
        GHArchiveDownloader("owner/alpha", "2025-06-03", "2025-06-03", base_url="  ")


def test_constants_point_to_gharchive_and_mirror():
    assert GHARCHIVE_BASE_URL == "https://data.gharchive.org/"
    assert DEFAULT_BASE_URL.startswith("https://huggingface.co/datasets/")
    assert DEFAULT_BASE_URL.endswith("/")


# ---------------------------------------------------- запуск по имени конфига


def test_download_from_config_runs_repositories_by_config_name(tmp_path, server_pool):
    root, start = server_pool
    write_hour(
        root,
        "2025-06-03-10.json.gz",
        [
            event("d1", repo="huggingface/diffusers"),
            event("d2", repo="lllyasviel/ControlNet"),  # в конфиге ключ с заглавной C
            event("d3", repo="other/beta"),
            event("d4", repo="huggingface/transformers"),  # другая тема — в фильтр не входит
        ],
    )
    base_url, log = start()
    raw_dir = tmp_path / "raw"

    results = download_from_config(
        "pipeline_config",
        topics=("diffusion",),
        start_date="2025-06-03",
        end_date="2025-06-03",
        hours=(10,),
        base_url=base_url,
        raw_dir=raw_dir,
    )

    # репозитории темы diffusion из configs/pipeline_config.json в порядке topics_mapping
    assert list(results) == [
        "lllyasviel/ControlNet",
        "huggingface/diffusers",
        "comfyanonymous/ComfyUI",
        "CompVis/stable-diffusion",
    ]
    assert results["lllyasviel/ControlNet"].rows_matched == 1
    assert results["huggingface/diffusers"].rows_matched == 1
    assert results["huggingface/diffusers"].rows_total == 4
    assert results["comfyanonymous/ComfyUI"].rows_matched == 0

    # RAW скачан один раз, второй репозиторий переиспользовал файл
    assert len(log) == 1
    assert (raw_dir / "2025-06-03" / "10.json.gz").exists()

    # у каждого репозитория своя подвыборка и своя запись в манифесте
    assert _ids_in_gz(
        raw_dir / "targets" / "lllyasviel__controlnet" / "2025-06-03" / "10.events.jsonl.gz"
    ) == ["d2"]
    assert _ids_in_gz(
        raw_dir / "targets" / "huggingface__diffusers" / "2025-06-03" / "10.events.jsonl.gz"
    ) == ["d1"]
    manifest = json.loads((raw_dir / "raw_manifest.json").read_text(encoding="utf-8"))
    targets = manifest["files"]["2025-06-03-10.json.gz"]["targets"]
    assert set(targets) == {
        "repo:lllyasviel/controlnet",
        "repo:huggingface/diffusers",
        "repo:comfyanonymous/comfyui",
        "repo:compvis/stable-diffusion",
    }

    print(
        "\n[config:pipeline_config topics=diffusion] "
        + ", ".join(
            f"{repo}: +{res.rows_matched}/{res.rows_total} {res.elapsed_s:.4f}s"
            for repo, res in results.items()
        )
    )
    assert all(res.elapsed_s > 0 for res in results.values())


def test_download_from_config_takes_window_hours_and_repos_from_config(tmp_path, server_pool):
    root, start = server_pool
    write_hour(
        root, "2025-06-03-10.json.gz", [event("e1", repo="owner/alpha"), event("e2", repo="other/beta")]
    )
    write_hour(
        root, "2025-06-03-11.json.gz", [event("e3", repo="owner/alpha", created_at="2025-06-03T11:00:00Z")]
    )
    base_url, log = start()

    cfg_dir = tmp_path / "configs"
    cfg_dir.mkdir()
    (cfg_dir / "custom.json").write_text(
        json.dumps(
            {
                "source": {
                    "base_url": "https://data.gharchive.org/",  # переопределяется аргументом base_url
                    "window": {"start": "2025-06-03", "end": "2025-06-03"},
                    "hours": [10, 11],
                },
                "topics_mapping": {"owner/alpha": "ml", "other/beta": "cnn"},
            }
        ),
        encoding="utf-8",
    )
    raw_dir = tmp_path / "raw"

    results = download_from_config("custom", config_dir=cfg_dir, base_url=base_url, raw_dir=raw_dir)

    assert list(results) == ["owner/alpha", "other/beta"]
    assert results["owner/alpha"].hours == (10, 11)
    assert results["owner/alpha"].start_date == date(2025, 6, 3)
    assert results["owner/alpha"].rows_total == 3
    assert results["owner/alpha"].rows_matched == 2
    assert results["other/beta"].rows_matched == 1
    assert len(log) == 2  # два часовых файла, каждый скачан один раз
    assert _ids_in_gz(raw_dir / "targets" / "owner__alpha" / "2025-06-03" / "10.events.jsonl.gz") == ["e1"]


def test_download_from_config_repos_filter_and_errors(tmp_path, server_pool):
    root, start = server_pool
    write_hour(
        root,
        "2025-06-03-10.json.gz",
        [event("t1", repo="huggingface/transformers"), event("t2", repo="huggingface/diffusers")],
    )
    base_url, _log = start()
    raw_dir = tmp_path / "raw"
    common = {
        "start_date": "2025-06-03",
        "end_date": "2025-06-03",
        "hours": (10,),
        "base_url": base_url,
        "raw_dir": raw_dir,
    }

    results = download_from_config("pipeline_config", repos=["HuggingFace/Transformers"], **common)
    assert list(results) == ["huggingface/transformers"]
    assert results["huggingface/transformers"].rows_matched == 1

    with pytest.raises(ConfigError, match="нет репозиториев"):
        download_from_config("pipeline_config", repos=["foo/bar"], **common)
    with pytest.raises(ConfigError, match="нет тем"):
        download_from_config("pipeline_config", topics=["nope"], **common)
    with pytest.raises(ConfigError, match="не найден"):
        download_from_config("no-such-config", **common)


def test_cli_main_runs_by_config_name(tmp_path, server_pool, capsys):
    root, start = server_pool
    write_hour(root, "2025-06-03-10.json.gz", [event("c1", repo="owner/alpha")])
    write_hour(
        root, "2025-06-03-11.json.gz", [event("c2", repo="owner/alpha", created_at="2025-06-03T11:00:00Z")]
    )
    base_url, log = start()

    cfg_dir = tmp_path / "configs"
    cfg_dir.mkdir()
    (cfg_dir / "cli_demo.json").write_text(
        json.dumps(
            {
                "source": {"window": {"start": "2025-06-03", "end": "2025-06-03"}, "hours": [10, 11]},
                "topics_mapping": {"owner/alpha": "ml"},
            }
        ),
        encoding="utf-8",
    )
    raw_dir = tmp_path / "raw"

    exit_code = main(
        [
            "--config",
            "cli_demo",
            "--config-dir",
            str(cfg_dir),
            "--base-url",
            base_url,
            "--raw-dir",
            str(raw_dir),
        ]
    )

    out = capsys.readouterr().out
    assert exit_code == 0
    assert "Конфиг: cli_demo" in out
    assert "owner/alpha" in out
    assert "совпадений=2" in out
    assert len(log) == 2


# ------------------------------------------------------- реальный источник (флагом)


@pytest.mark.network
@pytest.mark.skipif(
    os.environ.get("RUN_NETWORK_TESTS") != "1",
    reason="реальный источник: включить RUN_NETWORK_TESTS=1",
)
def test_live_mirror_download_measures_time(tmp_path):
    """Скачивает один реальный часовой файл (2025-06-03, 10 UTC) и замеряет время."""
    raw_dir = tmp_path / "raw"
    downloader = GHArchiveDownloader(
        "huggingface/transformers",
        "2025-06-03",
        "2025-06-03",
        base_url=DEFAULT_BASE_URL,
        raw_dir=raw_dir,
        hours=(10,),
        timeout=180,
    )
    wall_start = time.perf_counter()
    result = downloader.run()
    wall = time.perf_counter() - wall_start

    print(
        f"\n[live] файл={result.files[0].name}, {result.bytes_downloaded / 1e6:.1f} МБ, "
        f"событий={result.rows_total}, совпадений={result.rows_matched}, "
        f"elapsed_s={result.elapsed_s:.2f}, wall={wall:.2f}"
    )
    assert result.files_downloaded == 1
    assert result.bytes_downloaded > 50_000_000
    assert result.rows_total > 100_000
    assert result.rows_matched >= 1
    assert result.elapsed_s < 300


@pytest.mark.network
@pytest.mark.skipif(
    os.environ.get("RUN_NETWORK_TESTS") != "1",
    reason="реальный источник: включить RUN_NETWORK_TESTS=1",
)
def test_live_config_run_by_name_measures_time(tmp_path):
    """Запуск по имени конфига на реальном источнике: diffusers, 2025-06-03 10 UTC."""
    raw_dir = tmp_path / "raw"
    wall_start = time.perf_counter()
    results = download_from_config(
        "pipeline_config",
        repos=("huggingface/diffusers",),
        start_date="2025-06-03",
        end_date="2025-06-03",
        hours=(10,),
        raw_dir=raw_dir,
        timeout=180,
    )
    wall = time.perf_counter() - wall_start

    parts = ", ".join(
        f"{repo}: +{res.rows_matched}/{res.rows_total} за {res.elapsed_s:.2f}s"
        for repo, res in results.items()
    )
    print(f"\n[live config] repos=diffusers, {parts}; wall={wall:.2f}s")

    assert list(results) == ["huggingface/diffusers"]
    assert results["huggingface/diffusers"].rows_matched >= 1
    assert results["huggingface/diffusers"].rows_total > 100_000
    assert wall < 300
