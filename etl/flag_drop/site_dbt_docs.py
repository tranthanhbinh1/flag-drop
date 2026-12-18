import os
import subprocess
from collections.abc import Mapping
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlparse

from dotenv import find_dotenv, load_dotenv

from flag_drop.site_data import SITE_EXTRACTS_DIR

DBT_PROJECT_DIR = Path(__file__).resolve().parents[1] / "dbt"
SITE_DBT_DOCS = SITE_EXTRACTS_DIR.parent / "dbt" / "index.html"
SECRET_ENV = ("MINIO_SECRET_KEY", "DAGSTER_PG_PASSWORD", "RAW_DATA_DIR")


def scrub(html: str, project_dir: Path) -> str:
    """dbt records each seed's absolute `root_path`; the public copy keeps it relative to the dbt project."""
    return html.replace(str(project_dir), ".")


def forbidden(env: Mapping[str, str], home: Path) -> dict[str, str]:
    """Values the public docs must never contain, by name.

    The endpoint is matched as host:port, since a bare "localhost" appears in the docs' own JavaScript.
    """
    values = {name: env[name] for name in SECRET_ENV if env.get(name)}
    values["home directory"] = str(home)
    if endpoint := urlparse(env.get("MINIO_ENDPOINT", "")).netloc:
        values["MinIO endpoint"] = endpoint
    return values


def leaks(html: str, values: Mapping[str, str]) -> list[str]:
    return sorted(name for name, value in values.items() if value in html)


def main() -> None:
    load_dotenv(find_dotenv(usecwd=True))
    with TemporaryDirectory() as target:
        subprocess.run(
            ["dbt", "docs", "generate", "--static", "--target-path", target],
            cwd=DBT_PROJECT_DIR,
            env={**os.environ, "DBT_PROFILES_DIR": str(DBT_PROJECT_DIR)},
            check=True,
        )
        html = scrub((Path(target) / "static_index.html").read_text(), DBT_PROJECT_DIR)
    found = leaks(html, forbidden(os.environ, Path.home()))
    if found:
        raise SystemExit(f"dbt docs not written: they contain {', '.join(found)}")
    SITE_DBT_DOCS.parent.mkdir(parents=True, exist_ok=True)
    SITE_DBT_DOCS.write_text(html)
    print(f"Wrote {SITE_DBT_DOCS} ({SITE_DBT_DOCS.stat().st_size / 1e6:.1f} MB)")


if __name__ == "__main__":
    main()
