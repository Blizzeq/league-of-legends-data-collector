import json
import re
from pathlib import Path

import pytest

from lol_collector import demo
from lol_collector.cli import main
from lol_collector.report import ReportOptions, build_html_report
from lol_collector.report.html import render
from lol_collector.storage import Store


@pytest.fixture(scope="module")
def demo_db(tmp_path_factory: pytest.TempPathFactory) -> Path:
    path = tmp_path_factory.mktemp("demo") / "demo.sqlite3"
    with Store(path) as store:
        demo.fill(store, 150)
    return path


def _payload(page: str) -> dict[str, object]:
    found = re.search(r'<script type="application/json" id="data">(.*?)</script>', page, re.S)
    assert found
    data = json.loads(found[1])
    assert isinstance(data, dict)
    return data


def _build(db: Path, out: Path, **options: object) -> dict[str, object]:
    with Store(db) as store:
        path = build_html_report(store, out, ReportOptions(**options))  # type: ignore[arg-type]
    return _payload(path.read_text(encoding="utf-8"))


def test_page_is_self_contained(demo_db: Path, tmp_path: Path) -> None:
    _build(demo_db, tmp_path / "r.html")
    page = (tmp_path / "r.html").read_text(encoding="utf-8")

    assert "{{" not in page
    assert not re.search(r'(?:src|href)="?https?:|url\(https?:', page)


def test_demo_report_is_marked_as_synthetic_and_has_a_model(demo_db: Path, tmp_path: Path) -> None:
    data = _build(demo_db, tmp_path / "r.html", player="Demo Player#DEMO")

    assert data["meta"]["synthetic"] is True  # type: ignore[index]
    assert data["surface"] and data["model"] and data["leads"]
    assert data["player"]["riot_id"] == "Demo Player#DEMO"  # type: ignore[index]


async def test_real_report_with_few_games_leaves_the_model_out(
    collected_db: Path, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    data = _build(collected_db, tmp_path / "r.html", player="Nobody#EUW")

    assert data["meta"]["synthetic"] is False  # type: ignore[index]
    assert data["surface"] is None and data["model"] is None
    assert data["player"] is None and "not found" in caplog.text


def test_hidden_banner_is_not_shown_by_its_own_display_rule() -> None:
    assert ".synthetic[hidden] { display: none; }" in render({})


def test_text_from_the_api_cannot_close_the_script_element() -> None:
    hostile = "</script><script>alert(1)</script><!--"

    page = render({"name": hostile})

    assert "alert(1)</script>" not in page
    assert _payload(page) == {"name": hostile}


def test_demo_command_then_report(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    db = str(tmp_path / "demo.sqlite3")

    assert main(["demo", "--db", db, "-n", "20"]) == 0
    assert main(["demo", "--db", db, "-n", "20"]) == 1  # never overwrites a database
    assert main(["report", "--db", db, "-o", "r.html"]) == 0
    assert (tmp_path / "r.html").is_file()
    assert main(["report", "--db", db, "-o", "r.xlsx"]) == 0
    assert (tmp_path / "r.xlsx").read_bytes()[:2] == b"PK"


def test_demo_data_is_reproducible(tmp_path: Path) -> None:
    rows = []
    for name in ("a", "b"):
        with Store(tmp_path / name) as store:
            demo.fill(store, 5)
            rows.append([(r["match_id"], r["kills"]) for r in store.iter_rows("participants")])
    assert rows[0] == rows[1]
