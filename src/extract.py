"""Скачивание часовых архивов GH Archive по репозиторию или пользователю.

GH Archive публикует весь публичный поток событий GitHub по часам:
``{base_url}/YYYY-MM-DD-H.json.gz``. Скачать «события одного репозитория» напрямую
нельзя, поэтому класс:

1) скачивает часовые файлы за диапазон дат в ``data/raw/YYYY-MM-DD/H.json.gz`` (RAW
   не изменяется);
2) потоково отбирает события целевого репозитория (``repo.name``) или пользователя
   (``actor.login``) в ``data/raw/targets/<slug>/YYYY-MM-DD/H.events.jsonl.gz``;
3) ведёт ``data/raw/raw_manifest.json`` (URL, SHA-256, размер, строки, совпадения);
4) при повторном запуске не скачивает и не переразбирает неизменённые файлы (NOOP).

Источник по умолчанию — зеркало GH Archive на Hugging Face (окно 2025-06-01..07):
``data.gharchive.org`` в этой сети отдаёт ~1,2 КБ/с на соединение, а его данные 2026
года деградированы по объёму. Для оригинального хоста достаточно передать
``base_url=GHARCHIVE_BASE_URL``.

Формат имени файла: час в имени — целое число без ведущего нуля (``2025-06-03-0.json.gz``,
``2025-06-03-10.json.gz``) — именно так устроены файлы у обоих источников.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import re
import time
import urllib.error
import urllib.request
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from http.client import HTTPException
from pathlib import Path

from .config import ConfigError, load_config, load_repositories

__all__ = [
    "DEFAULT_BASE_URL",
    "GHARCHIVE_BASE_URL",
    "HUGGINGFACE_MIRROR_BASE_URL",
    "DownloadResult",
    "FileResult",
    "GHArchiveDownloader",
    "SourceError",
    "download_from_config",
    "download_missing_raw",
    "parse_target",
]

GHARCHIVE_BASE_URL = "https://data.gharchive.org/"
HUGGINGFACE_MIRROR_BASE_URL = "https://huggingface.co/datasets/shivank21/gh_archive_june_week1/resolve/main/"
DEFAULT_BASE_URL = HUGGINGFACE_MIRROR_BASE_URL

_USER_AGENT = "study-block10-gh-archive-downloader/1.0"
_CHUNK = 1 << 20  # 1 МиБ

_REPO_RE = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
_USER_RE = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9_-]{0,38})")
_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")


class SourceError(RuntimeError):
    """Часовой файл не получен: сеть, HTTP-статус или исчерпаны повторы."""


def parse_target(target: str) -> tuple[str, str]:
    """Разобрать цель: ``owner/name`` — репозиторий, ``login`` / ``@login`` — пользователь.

    Возвращает пару ``(kind, normalized)``, где ``kind`` — ``"repo"`` или ``"user"``,
    а ``normalized`` — значение в нижнем регистре (GitHub не различает регистр имён).
    """
    if not isinstance(target, str):
        raise TypeError("target должен быть строкой")
    value = target.strip()
    if not value:
        raise ValueError("target не может быть пустым")
    if "/" in value:
        if not _REPO_RE.fullmatch(value):
            raise ValueError(f"Некорректное имя репозитория: {target!r} (ожидается owner/name)")
        return "repo", value.lower()
    value = value.removeprefix("@")
    if not _USER_RE.fullmatch(value):
        raise ValueError(f"Некорректное имя пользователя: {target!r}")
    return "user", value.lower()


def _parse_date(value: date | str, name: str) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        text = value.strip()
        if not _DATE_RE.fullmatch(text):
            raise ValueError(f"{name}: ожидается дата YYYY-MM-DD, получено {value!r}")
        try:
            return date.fromisoformat(text)
        except ValueError as exc:
            raise ValueError(f"{name}: некорректная дата {value!r}") from exc
    raise ValueError(f"{name}: ожидается date или строка YYYY-MM-DD")


def _slug(value: str) -> str:
    return re.sub(r"[^a-z0-9._-]+", "_", value.lower().replace("/", "__")).strip("_")


def _utcnow_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


@dataclass(frozen=True)
class FileResult:
    """Итог по одному часовому файлу."""

    date: date
    hour: int
    name: str
    url: str
    path: Path
    target_path: Path | None
    status: str  # "downloaded" | "noop"
    bytes_downloaded: int
    sha256: str
    rows_total: int
    rows_matched: int


@dataclass(frozen=True)
class DownloadResult:
    """Итог запуска :meth:`GHArchiveDownloader.run`."""

    target: str
    target_kind: str
    start_date: date
    end_date: date
    hours: tuple[int, ...]
    files: tuple[FileResult, ...]
    elapsed_s: float

    @property
    def files_total(self) -> int:
        return len(self.files)

    @property
    def files_downloaded(self) -> int:
        return sum(1 for item in self.files if item.status == "downloaded")

    @property
    def bytes_downloaded(self) -> int:
        return sum(item.bytes_downloaded for item in self.files)

    @property
    def rows_total(self) -> int:
        return sum(item.rows_total for item in self.files)

    @property
    def rows_matched(self) -> int:
        return sum(item.rows_matched for item in self.files)


class GHArchiveDownloader:
    """Скачать часовые архивы GH Archive за диапазон дат и отобрать события цели.

    Параметры
    ---------
    target:
        ``owner/repo`` — события репозитория (сравнение по ``repo.name``) или
        ``login`` (можно ``@login``) — события пользователя (``actor.login``).
    start_date, end_date:
        Границы окна включительно (``date`` или ``"YYYY-MM-DD"``).
    base_url:
        Шаблон источника; файл — ``{base_url}{YYYY-MM-DD}-{H}.json.gz``.
        По умолчанию — зеркало GH Archive на Hugging Face.
    raw_dir:
        Корень RAW-слоя (по умолчанию ``data/raw``).
    hours:
        Часы UTC, которые нужно брать в каждом дне (по умолчанию все 24).
        Полные сутки — 24 файла × ~60 МБ: для окна в 3 дня это ~4,6 ГБ.
    timeout, retries, retry_delay:
        Таймаут сокета (сек), число попыток и пауза между ними.

    Пример
    ------
    >>> dl = GHArchiveDownloader("huggingface/transformers", "2025-06-03", "2025-06-03",
    ...                          hours=(10,))
    >>> result = dl.run()
    >>> result.rows_matched
    26
    """

    def __init__(
        self,
        target: str,
        start_date: date | str,
        end_date: date | str,
        *,
        base_url: str = DEFAULT_BASE_URL,
        raw_dir: Path | str = Path("data/raw"),
        hours: Iterable[int] = range(24),
        timeout: float = 60.0,
        retries: int = 3,
        retry_delay: float = 0.5,
        user_agent: str = _USER_AGENT,
    ) -> None:
        self.target_kind, self.target = parse_target(target)
        self.start_date = _parse_date(start_date, "start_date")
        self.end_date = _parse_date(end_date, "end_date")
        if self.end_date < self.start_date:
            raise ValueError(
                f"end_date ({self.end_date.isoformat()}) раньше start_date ({self.start_date.isoformat()})"
            )

        try:
            hours_tuple = tuple(sorted({int(hour) for hour in hours}))
        except (TypeError, ValueError) as exc:
            raise ValueError("hours должен быть перечислением целых часов 0..23") from exc
        if not hours_tuple:
            raise ValueError("hours не может быть пустым")
        bad_hours = [hour for hour in hours_tuple if not 0 <= hour <= 23]
        if bad_hours:
            raise ValueError(f"Недопустимые часы (нужно 0..23): {bad_hours}")
        self.hours = hours_tuple

        if not isinstance(base_url, str) or not base_url.strip():
            raise ValueError("base_url не может быть пустым")
        self.base_url = base_url.strip() if base_url.strip().endswith("/") else base_url.strip() + "/"

        self.raw_dir = Path(raw_dir)
        self.timeout = float(timeout)
        self.retries = max(1, int(retries))
        self.retry_delay = max(0.0, float(retry_delay))
        self.user_agent = user_agent

        self.manifest_path = self.raw_dir / "raw_manifest.json"
        self.slug = _slug(self.target)
        self.target_key = f"{self.target_kind}:{self.target}"

    # ------------------------------------------------------------------ пути

    def iter_hourly_files(self) -> Iterator[tuple[date, int, str]]:
        """Часовые файлы окна: ``(дата, час, имя файла у источника)``."""
        day = self.start_date
        while day <= self.end_date:
            for hour in self.hours:
                yield day, hour, f"{day.isoformat()}-{hour}.json.gz"
            day += timedelta(days=1)

    def _url(self, name: str) -> str:
        return self.base_url + name

    def _raw_path(self, day: date, hour: int) -> Path:
        return self.raw_dir / day.isoformat() / f"{hour}.json.gz"

    def _target_path(self, day: date, hour: int) -> Path:
        return self.raw_dir / "targets" / self.slug / day.isoformat() / f"{hour}.events.jsonl.gz"

    # ------------------------------------------------------------- служебное

    @staticmethod
    def _sha256(path: Path) -> str:
        digest = hashlib.sha256()
        with open(path, "rb") as fh:
            while chunk := fh.read(_CHUNK):
                digest.update(chunk)
        return digest.hexdigest()

    def _load_manifest(self) -> dict:
        if not self.manifest_path.exists():
            return {"version": 1, "files": {}}
        try:
            data = json.loads(self.manifest_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise SourceError(f"Повреждён манифест {self.manifest_path}: {exc}") from exc
        if not isinstance(data, dict) or "files" not in data:
            raise SourceError(f"Неожиданный формат манифеста {self.manifest_path}")
        return data

    def _save_manifest(self, manifest: dict) -> None:
        manifest["version"] = 1
        manifest["base_url"] = self.base_url
        manifest["updated_at"] = _utcnow_iso()
        self.raw_dir.mkdir(parents=True, exist_ok=True)
        tmp = self.manifest_path.with_name(self.manifest_path.name + ".tmp")
        tmp.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(self.manifest_path)

    # -------------------------------------------------------------- скачивание

    def _download(self, url: str, dest: Path) -> tuple[str, int]:
        """Скачать ``url`` в ``dest`` атомарно; вернуть (sha256, размер в байтах)."""
        dest.parent.mkdir(parents=True, exist_ok=True)
        part = dest.with_name(dest.name + ".part")
        last_error: Exception | None = None
        for attempt in range(1, self.retries + 1):
            try:
                request = urllib.request.Request(
                    url, headers={"User-Agent": self.user_agent, "Accept-Encoding": "identity"}
                )
                digest = hashlib.sha256()
                size = 0
                with (
                    urllib.request.urlopen(request, timeout=self.timeout) as response,
                    open(part, "wb") as fh,
                ):
                    while chunk := response.read(_CHUNK):
                        fh.write(chunk)
                        digest.update(chunk)
                        size += len(chunk)
                part.replace(dest)
                return digest.hexdigest(), size
            except urllib.error.HTTPError as exc:
                part.unlink(missing_ok=True)
                if exc.code in (400, 401, 403, 404, 410):
                    raise SourceError(
                        f"HTTP {exc.code} для {url}: источник не отдаёт этот час "
                        "(зеркало покрывает только 2025-06-01..2025-06-07)"
                    ) from exc
                last_error = exc
            except urllib.error.URLError as exc:
                part.unlink(missing_ok=True)
                last_error = exc
            except (HTTPException, TimeoutError, OSError) as exc:
                part.unlink(missing_ok=True)
                last_error = exc
            if attempt < self.retries:
                time.sleep(self.retry_delay * attempt)
        raise SourceError(f"Не удалось скачать {url} за {self.retries} попытку(ок): {last_error}")

    # -------------------------------------------------------- разбор и фильтр

    def _matches(self, event: object) -> bool:
        if not isinstance(event, dict):
            return False
        if self.target_kind == "repo":
            repo = event.get("repo")
            name = repo.get("name") if isinstance(repo, dict) else None
            return isinstance(name, str) and name.strip().lower() == self.target
        actor = event.get("actor")
        login = actor.get("login") if isinstance(actor, dict) else None
        return isinstance(login, str) and login.strip().lower() == self.target

    def _scan_and_filter(self, source: Path, target_dst: Path) -> tuple[int, int]:
        """Пройти gz-JSONL, посчитать строки и записать совпавшие события в gz-JSONL.

        Пишутся исходные строки без изменений. Строки, не являющиеся JSON, учитываются
        в ``rows_total``, но не считаются совпадениями. Если совпадений 0, файл-результат
        не создаётся.
        """
        rows_total = 0
        rows_matched = 0
        tmp = target_dst.with_name(target_dst.name + ".tmp")
        target_dst.parent.mkdir(parents=True, exist_ok=True)
        try:
            with gzip.open(source, "rb") as fh, gzip.open(tmp, "wb") as out:
                for raw_line in fh:
                    line = raw_line.strip()
                    if not line:
                        continue
                    rows_total += 1
                    try:
                        event = json.loads(line)
                    except (json.JSONDecodeError, UnicodeDecodeError):
                        continue
                    if self._matches(event):
                        rows_matched += 1
                        out.write(line + b"\n")
        except (OSError, EOFError) as exc:
            tmp.unlink(missing_ok=True)
            raise SourceError(f"Повреждённый gzip-JSONL: {source}: {exc}") from exc
        if rows_matched:
            tmp.replace(target_dst)
        else:
            tmp.unlink(missing_ok=True)
            target_dst.unlink(missing_ok=True)
        return rows_total, rows_matched

    # -------------------------------------------------------------------- run

    def run(self) -> DownloadResult:
        """Скачать файлы окна и обновить RAW-подвыборку цели. Возвращает итог с таймингом."""
        started = time.perf_counter()
        manifest = self._load_manifest()
        entries = manifest.setdefault("files", {})
        results: list[FileResult] = []

        for day, hour, name in self.iter_hourly_files():
            url = self._url(name)
            raw_path = self._raw_path(day, hour)
            target_path = self._target_path(day, hour)
            entry = entries.setdefault(name, {})
            status = "noop"
            bytes_downloaded = 0

            current_sha = self._sha256(raw_path) if raw_path.exists() else None
            if current_sha is None or entry.get("sha256") != current_sha:
                current_sha, bytes_downloaded = self._download(url, raw_path)
                status = "downloaded"
                entry.pop("rows_total", None)
            entry.update(
                {
                    "url": url,
                    "path": raw_path.relative_to(self.raw_dir).as_posix(),
                    "bytes": raw_path.stat().st_size,
                    "sha256": current_sha,
                    "status": status,
                    "updated_at": _utcnow_iso(),
                }
            )

            targets = entry.setdefault("targets", {})
            target_info = targets.get(self.target_key)
            need_filter = (
                target_info is None
                or target_info.get("source_sha256") != current_sha
                or "rows_total" not in entry
                or (int(target_info.get("rows_matched", 0)) > 0 and not target_path.exists())
            )
            if need_filter:
                rows_total, rows_matched = self._scan_and_filter(raw_path, target_path)
                entry["rows_total"] = rows_total
                targets[self.target_key] = {
                    "path": target_path.relative_to(self.raw_dir).as_posix() if rows_matched else None,
                    "rows_matched": rows_matched,
                    "source_sha256": current_sha,
                    "updated_at": _utcnow_iso(),
                }
            else:
                assert target_info is not None  # need_filter=False возможен только при записи цели
                rows_total = int(entry["rows_total"])
                rows_matched = int(target_info["rows_matched"])

            self._save_manifest(manifest)
            results.append(
                FileResult(
                    date=day,
                    hour=hour,
                    name=name,
                    url=url,
                    path=raw_path,
                    target_path=target_path if rows_matched else None,
                    status=status,
                    bytes_downloaded=bytes_downloaded,
                    sha256=current_sha,
                    rows_total=rows_total,
                    rows_matched=rows_matched,
                )
            )

        elapsed = time.perf_counter() - started
        return DownloadResult(
            target=self.target,
            target_kind=self.target_kind,
            start_date=self.start_date,
            end_date=self.end_date,
            hours=self.hours,
            files=tuple(results),
            elapsed_s=elapsed,
        )


def download_from_config(
    config_name: str,
    *,
    raw_dir: Path | str = Path("data/raw"),
    config_dir: Path | str | None = None,
    repos: Iterable[str] | None = None,
    topics: Iterable[str] | None = None,
    start_date: date | str | None = None,
    end_date: date | str | None = None,
    hours: Iterable[int] | None = None,
    base_url: str | None = None,
    timeout: float = 60.0,
    retries: int = 3,
    retry_delay: float = 0.5,
) -> dict[str, DownloadResult]:
    """Запуск скачивания по имени конфига: все репозитории из его ``topics_mapping``.

    ``config_name`` — имя файла из ``configs/`` (например, ``"repositories"``).
    ``source.base_url``, ``source.window`` и ``source.hours`` берутся из конфига;
    аргументы ``base_url``, ``start_date``/``end_date``, ``hours`` их переопределяют.
    ``repos`` / ``topics`` ограничивают набор репозиториев (без учёта регистра).

    Возвращает словарь ``{repo: DownloadResult}`` в порядке конфига. RAW-файл каждого
    часа скачивается один раз и переиспользуется всеми репозиториями (общий ``raw_dir``).
    """
    config = load_config(config_name, config_dir)
    entries = load_repositories(config_name, config_dir)

    if repos is not None:
        wanted = {parse_target(repo)[1] for repo in repos}
        known = {repo.lower() for repo, _topic in entries}
        unknown = sorted(wanted - known)
        if unknown:
            raise ConfigError(f"В конфиге {config_name!r} нет репозиториев: {unknown}")
        entries = [(repo, topic) for repo, topic in entries if repo.lower() in wanted]
    if topics is not None:
        wanted_topics = {str(topic).strip().lower() for topic in topics}
        known_topics = {topic.lower() for _repo, topic in entries}
        unknown_topics = sorted(wanted_topics - known_topics)
        if unknown_topics:
            raise ConfigError(f"В конфиге {config_name!r} нет тем: {unknown_topics}")
        entries = [(repo, topic) for repo, topic in entries if topic.lower() in wanted_topics]
    if not entries:
        raise ConfigError(f"Фильтр не оставил репозиториев из конфига {config_name!r}")

    source = config.get("source") or {}
    effective_base_url = base_url or source.get("base_url") or DEFAULT_BASE_URL
    window = source.get("window") or {}
    effective_start = start_date if start_date is not None else window.get("start")
    effective_end = end_date if end_date is not None else window.get("end")
    if effective_start is None or effective_end is None:
        raise ConfigError("Не задано окно дат: нужны start_date/end_date или source.window в конфиге")
    if hours is not None:
        effective_hours: Iterable[int] = hours
    elif source.get("hours") is not None:
        effective_hours = source["hours"]
    else:
        effective_hours = range(24)

    results: dict[str, DownloadResult] = {}
    for repo, _topic in entries:
        downloader = GHArchiveDownloader(
            repo,
            effective_start,
            effective_end,
            base_url=effective_base_url,
            raw_dir=raw_dir,
            hours=effective_hours,
            timeout=timeout,
            retries=retries,
            retry_delay=retry_delay,
        )
        results[repo] = downloader.run()
    return results


def download_missing_raw(cfg: dict) -> dict:
    """Докачать в RAW часовые файлы окна конфига, которых нет или у которых другой sha256."""
    window = cfg["source"]["window"]
    dl = GHArchiveDownloader(
        "raw/hourly",
        window["start"],
        window["end"],
        base_url=cfg["source"]["base_url"],
        raw_dir=cfg["paths"]["raw"],
        hours=cfg["source"]["hours"] or range(24),
        timeout=180.0,
        retries=3,
    )
    manifest = dl._load_manifest()
    entries = manifest.setdefault("files", {})
    downloaded, skipped, total_bytes = 0, 0, 0
    for day, hour, name in dl.iter_hourly_files():
        raw_path = dl._raw_path(day, hour)
        url = dl._url(name)
        entry = entries.setdefault(name, {})
        sha = dl._sha256(raw_path) if raw_path.exists() else None
        if sha is not None and entry.get("sha256") == sha:
            skipped += 1
            continue
        sha, size = dl._download(url, raw_path)
        entry.update(
            {
                "url": url,
                "path": f"{day.isoformat()}/{hour}.json.gz",
                "bytes": raw_path.stat().st_size,
                "sha256": sha,
                "status": "downloaded",
                "updated_at": _utcnow_iso(),
            }
        )
        downloaded += 1
        total_bytes += size
        dl._save_manifest(manifest)
    dl._save_manifest(manifest)
    return {"files": downloaded + skipped, "downloaded": downloaded, "skipped": skipped, "bytes": total_bytes}


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m src.extract",
        description="GH Archive: скачать RAW и подвыборки репозиториев по конфигу configs/<name>.json",
    )
    parser.add_argument(
        "--config",
        "-c",
        default="pipeline_config",
        help="имя конфига из configs/ (по умолчанию pipeline_config)",
    )
    parser.add_argument("--repos", nargs="+", help="ограничить репозиториями owner/name")
    parser.add_argument("--topics", nargs="+", help="ограничить темами (ml, transformers, cnn, diffusion)")
    parser.add_argument(
        "--start", dest="start_date", help="дата начала YYYY-MM-DD (иначе source.window.start)"
    )
    parser.add_argument("--end", dest="end_date", help="дата конца YYYY-MM-DD (иначе source.window.end)")
    parser.add_argument("--hours", nargs="+", type=int, help="часы UTC 0..23 (иначе source.hours или все 24)")
    parser.add_argument("--base-url", help="переопределить источник")
    parser.add_argument("--raw-dir", default="data/raw", help="корень RAW (по умолчанию data/raw)")
    parser.add_argument("--config-dir", default=None, help="каталог конфигов (по умолчанию configs/)")
    parser.add_argument("--timeout", type=float, default=60.0, help="таймаут сокета, сек")
    parser.add_argument("--retries", type=int, default=3, help="число попыток на файл")
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI: ``python -m src.extract`` (см. ``--help``)."""
    args = _build_arg_parser().parse_args(argv)
    results = download_from_config(
        args.config,
        raw_dir=args.raw_dir,
        config_dir=args.config_dir,
        repos=args.repos,
        topics=args.topics,
        start_date=args.start_date,
        end_date=args.end_date,
        hours=args.hours,
        base_url=args.base_url,
        timeout=args.timeout,
        retries=args.retries,
    )
    print(f"Конфиг: {args.config}")
    for repo, result in results.items():
        print(
            f"  {repo:50s} файлов={result.files_downloaded}/{result.files_total} "
            f"скачано={result.bytes_downloaded / 1e6:.1f} МБ строк={result.rows_total} "
            f"совпадений={result.rows_matched} {result.elapsed_s:.2f} с"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
