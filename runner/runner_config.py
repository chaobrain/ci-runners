"""Shared TOML settings for the Runner scripts and optional proxy."""
from pathlib import Path
import re
import socket
import sys
import tomllib
from urllib.parse import urlsplit


def Runner_Load(path: Path) -> dict:
    with path.open("rb") as stream:
        settings = tomllib.load(stream)

    def _runner_string(value):
        return isinstance(value, str) and bool(value.strip()) and not any(char in value for char in "\r\n\0")

    fields = {"runner_url", "runner_name_prefix", "runner_group", "runner_control_python",
              "runner_template", "runner_root", "runner_privacy_dir", "ci_pip_lock"}
    if set(settings) - fields - {"runner_count", "proxy"}:
        raise ValueError("unknown Runner configuration field")
    for key in fields & settings.keys():
        if not _runner_string(settings[key]):
            raise ValueError(f"invalid Runner setting: {key}")
    url = settings.get("runner_url", "")
    if not url.startswith("https://") or not urlsplit(url).hostname or any(char in url for char in "@?#"):
        raise ValueError("runner_url must be an HTTPS URL without credentials")
    count = settings.setdefault("runner_count", 20)
    prefix = settings.setdefault("runner_name_prefix", socket.gethostname().split(".")[0] + "-slurm")
    if type(count) is not int or count < 1:
        raise ValueError("runner_count must be positive")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", prefix):
        raise ValueError("invalid runner_name_prefix")
    if "proxy" not in settings:
        return settings
    proxy = settings["proxy"]
    required = {"upstream_host", "upstream_user", "local_user", "gost_binary"}
    if not isinstance(proxy, dict) or set(proxy) - required - {"upstream_port", "local_port", "expected_user", "no_proxy"}:
        raise ValueError("invalid [proxy] table; set Runner options at the top level")
    for key in required:
        if not _runner_string(proxy.get(key)):
            raise ValueError(f"invalid proxy setting: {key}")
    for key in ("upstream_port", "local_port"):
        if type(proxy.get(key)) is not int or not 1 <= proxy[key] <= 65535:
            raise ValueError(f"invalid proxy setting: {key}")
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", proxy["local_user"]) or not isinstance(proxy.get("expected_user", ""), str):
        raise ValueError("invalid proxy user")
    exclusions = proxy.get("no_proxy", [])
    if not isinstance(exclusions, list) or any(not _runner_string(item) or "," in item for item in exclusions):
        raise ValueError("no_proxy must be a list of host names or addresses")
    return settings


if __name__ == "__main__":
    try:
        for key, value in Runner_Load(Path(sys.argv[1])).items():
            if key != "proxy":
                print(f"{key.upper()}={value}")
    except (OSError, ValueError) as error:
        sys.exit(f"runner.toml: {error}")
