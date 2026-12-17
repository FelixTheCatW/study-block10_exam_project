"""Общие настройки pytest.

На этой машине каталог basetemp после первого запуска становится недоступен для чтения
(``PermissionError: [WinError 5]``): штатный ``C:\\Temp\\pytest-of-Ivan`` и фиксированный
``.pytest_tmp`` ломают все последующие запуски на этапе очистки. Поэтому, если
``--basetemp`` не задан явно в командной строке, каждый запуск получает новый уникальный
каталог во временной папке ОС.
"""

from __future__ import annotations

import tempfile

import pytest


def pytest_configure(config: pytest.Config) -> None:
    args = " ".join(str(arg) for arg in config.invocation_params.args)
    if "--basetemp" not in args:
        config.option.basetemp = tempfile.mkdtemp(prefix="pytest-block10-")


@pytest.fixture(scope="session")
def spark():
    """SparkSession на всю сессию тестов (запускается один раз)."""
    from src.spark_session import get_spark

    session = get_spark()
    yield session
    session.stop()
