"""The Docker-free Marquez setup (governance/marquez_local/): script and configuration
agree with each other and with the ports Airflow and the Docker stack use."""
import re
import subprocess
from pathlib import Path

import yaml

from segmentation.config import REPO_ROOT

LOCAL = REPO_ROOT / "governance" / "marquez_local"
SCRIPT = LOCAL / "marquez.sh"


def config():
    return yaml.safe_load((LOCAL / "marquez.yml").read_text())


def script_var(name):
    return re.search(rf"\b{name}=(\S+)", SCRIPT.read_text()).group(1)


def test_script_is_valid_bash():
    subprocess.run(["bash", "-n", str(SCRIPT)], check=True)


def test_script_lists_its_commands():
    text = SCRIPT.read_text()
    for command in ("install", "install-web", "start", "stop", "status", "uninstall"):
        assert re.search(rf"^\s+{command}\)", text, re.M), command


def test_api_ports_match_the_docker_stack():
    # same host ports as docker-compose.yml, so one Airflow configuration fits both
    server = config()["server"]
    assert server["applicationConnectors"][0]["port"] == int(script_var("API_PORT")) == 5002
    assert server["adminConnectors"][0]["port"] == int(script_var("ADMIN_PORT")) == 5003
    compose = (REPO_ROOT / "docker-compose.yml").read_text()
    assert '"5002:5000"' in compose and '"3001:3000"' in compose
    assert script_var("WEB_PORT") == "3001"


def test_api_and_database_listen_on_localhost_only():
    server = config()["server"]
    assert server["applicationConnectors"][0]["bindHost"] == "127.0.0.1"
    assert server["adminConnectors"][0]["bindHost"] == "127.0.0.1"
    assert "listen_addresses = '127.0.0.1'" in SCRIPT.read_text()


def test_database_port_matches_and_avoids_airflows_postgres():
    url = config()["db"]["url"]
    assert url == f"jdbc:postgresql://127.0.0.1:{script_var('PG_PORT')}/marquez"
    assert script_var("PG_PORT") != "5432"


def test_jar_version_matches_the_docker_images():
    compose = (REPO_ROOT / "docker-compose.yml").read_text()
    assert f"marquezproject/marquez:{script_var('VERSION')}" in compose
    assert re.fullmatch(r"[0-9a-f]{64}", script_var("JAR_SHA256"))


def test_marquez_tags_used_by_the_inventory_exist():
    from segmentation.governance import load_inventory

    tags = {t["name"] for t in config()["tags"]}
    used = {c["marquez_tag"] for c in load_inventory()["classes"].values() if "marquez_tag" in c}
    assert used <= tags


def _fetch_web():
    import importlib.util

    spec = importlib.util.spec_from_file_location("fetch_web", LOCAL / "fetch_web.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _member(name, kind=None):
    import tarfile

    m = tarfile.TarInfo(name)
    m.type = kind or tarfile.REGTYPE
    return m


def test_fetch_web_extracts_only_the_ui_files():
    wanted = _fetch_web().wanted
    for name in ("usr/src/app/dist/index.html", "usr/src/app/dist/js/main.js",
                 "usr/src/app/setupProxy.js", "usr/src/app/package-lock.json"):
        assert wanted(_member(name)), name
    for name in ("usr/src/app/src/index.tsx", "etc/passwd", "usr/src/app/node_modules/x/index.js",
                 "usr/src/app/dist/../../../etc/passwd"):
        assert not wanted(_member(name)), name


def test_fetch_web_skips_links():
    import tarfile

    link = _member("usr/src/app/dist/evil", tarfile.SYMTYPE)
    assert not _fetch_web().wanted(link)


def test_installs_outside_the_repo():
    assert "$HOME/.local/share/marquez" in SCRIPT.read_text()
    assert not Path(LOCAL / "pgdata").exists()
