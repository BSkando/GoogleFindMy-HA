# tests/test_login_app_static.py
"""Static guards for the Home Assistant app ``googlefindmy_signin``.

The app shows Google's sign-in page on a page of its own inside Home Assistant.
The Supervisor builds it locally (no ``image:``), so these guards pin the
manifest and the build inputs:

* ``config.yaml`` keeps the security-relevant settings: no published image, only
  amd64 and aarch64, manual boot, nothing mapped but ``/share``, no port on the
  network, ingress as the only way in, no access to the Supervisor or to Home
  Assistant, no extra privileges, and no options.
* No ``build.json``/``build.yaml``: current Supervisor releases warn that the file
  is deprecated and only pass ``BUILD_FROM`` with it; the base image lives in the
  ``FROM`` line instead.
* The image holds nothing of this repository but ``app/``, and starts it without
  a shell script in between.
* A digest of the build inputs is paired with ``version``. Without a new version
  the Supervisor offers no update, so a changed build input that keeps the old
  version would never reach an installed app. The maintainer assigns versions.
* The app listens where the manifest says, and writes where the integration
  looks.
* Python names a reason only; the page has the text for every one of them.
"""

from __future__ import annotations

import ast
import hashlib
import re
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[1]
APP = ROOT / "googlefindmy_signin"

ALLOWED_ARCH = {"amd64", "aarch64"}
# Everything the manifest may say. A new key is a decision, not an oversight.
ALLOWED_KEYS = {
    "name",
    "version",
    "slug",
    "description",
    "url",
    "stage",
    "arch",
    "boot",
    "map",
    "ingress",
    "ingress_port",
    "panel_icon",
}
# Named one by one as well, so that a failure says what went wrong.
FORBIDDEN_KEYS = {
    "image",
    "ports",
    "hassio_api",
    "hassio_role",
    "homeassistant_api",
    "auth_api",
    "docker_api",
    "privileged",
    "full_access",
    "host_network",
    "host_pid",
    "host_ipc",
    "host_dbus",
    "host_uts",
    "devices",
    "usb",
    "uart",
    "gpio",
    "kernel_modules",
    "audio",
    "video",
    "apparmor",
    "watchdog",
    "ingress_stream",
    "options",
    "schema",
}

# Build inputs covered by the digest pin, in a fixed order.
DIGEST_INPUTS = ("Dockerfile", "app/login.py", "app/page.html", "config.yaml")
# Version -> sha256 of the build inputs. Pair a new entry for every change; the
# maintainer assigns the version.
PINNED_BUILD_DIGESTS = {
    "0.1.0": "a16aa9b26c587a2767d89ae08ce42104874268bb261e3a445d4c09c8902659b5",
    "0.1.1": "20b39e579e3ca36f4d03665fb997b2925c9359d23f6e6aaf90b4615c740474f0",
    "0.1.2": "2eaacdb8e974a133c19f6ae297f3a0e1a9c52ec0a0291c2fd5655bde0b45b792",
}


def _config() -> dict[str, Any]:
    data = yaml.safe_load((APP / "config.yaml").read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    return data


def _dockerfile_lines() -> list[str]:
    text = (APP / "Dockerfile").read_text(encoding="utf-8")
    return [line.strip() for line in text.splitlines()]


def test_the_image_takes_a_later_gpsoauth() -> None:
    """The root ``AGENTS.md`` wants a floor for it, so that a rebuild brings fixes."""
    text = (APP / "Dockerfile").read_text(encoding="utf-8")
    # In quotes: the shell would read a bare ``>`` as a redirection.
    assert re.findall(r"\S*gpsoauth\S*", text) == ["'gpsoauth>=3.0.1'"]


def _constant(name: str) -> Any:
    """Return a constant of ``app/login.py`` without running the file."""
    tree = ast.parse((APP / "app" / "login.py").read_text(encoding="utf-8"))
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == name
            for target in node.targets
        ):
            value = node.value
            if isinstance(value, ast.Call):  # Path("...")
                value = value.args[0]
            return ast.literal_eval(value)
    raise AssertionError(f"{name} not found in app/login.py")


def test_app_is_built_locally_without_extra_rights() -> None:
    config = _config()
    present = FORBIDDEN_KEYS & set(config)
    assert not present, f"keys not allowed in the app manifest: {sorted(present)}"
    unknown = set(config) - ALLOWED_KEYS
    assert not unknown, f"keys this test does not know: {sorted(unknown)}"


def test_app_identity_and_stage() -> None:
    config = _config()
    assert config["slug"] == "googlefindmy_signin"
    assert isinstance(config["version"], str) and config["version"]
    assert config["stage"] == "experimental"
    assert config["url"] == "https://github.com/BSkando/GoogleFindMy-HA"


def test_architectures_are_amd64_and_aarch64_only() -> None:
    arch = set(_config()["arch"])
    assert arch, "arch must not be empty"
    assert arch <= ALLOWED_ARCH, (
        f"unsupported architectures: {sorted(arch - ALLOWED_ARCH)}"
    )


def test_boot_is_manual() -> None:
    config = _config()
    assert config["boot"] == "manual"
    assert config.get("startup", "application") != "services"


def test_only_share_is_mapped() -> None:
    maps = [(entry["type"], entry.get("read_only", True)) for entry in _config()["map"]]
    assert maps == [("share", False)]


def test_ingress_is_the_only_way_in() -> None:
    config = _config()
    assert config["ingress"] is True
    assert "ports" not in config
    # The app listens on the port the Supervisor's proxy is sent to, and admits
    # nothing but that proxy.
    assert config["ingress_port"] == _constant("PORT")
    assert _constant("INGRESS_PROXY") == "172.30.32.2"


def test_the_result_goes_where_the_integration_looks() -> None:
    assert _constant("OUTPUT") == "/share/googlefindmy/secrets.json"


def test_both_apps_of_the_repository_are_known() -> None:
    names = {"config.json", "config.yaml", "config.yml"}
    found = sorted(
        path.relative_to(ROOT).as_posix()
        for path in ROOT.rglob("config.*")
        if path.name in names
        and not any(part.startswith(".") for part in path.relative_to(ROOT).parts)
    )
    assert found == [
        "googlefindmy_login/config.yaml",
        "googlefindmy_signin/config.yaml",
    ]


def test_no_deprecated_build_file() -> None:
    leftovers = [
        name
        for name in ("build.json", "build.yaml", "build.yml")
        if (APP / name).exists()
    ]
    assert not leftovers, f"deprecated build file present: {leftovers}"


def test_the_image_holds_the_app_and_nothing_else_of_the_repository() -> None:
    lines = _dockerfile_lines()
    copies = [line for line in lines if line.startswith(("COPY ", "ADD "))]
    assert copies == ["COPY --from=build / /", "COPY app/ /app/"]
    assert 'CMD ["python3", "/app/login.py"]' in lines
    assert not [line for line in lines if line.startswith("ENTRYPOINT ")]
    # No BUILD_FROM: the base image is named in the FROM line.
    bases = [line for line in lines if line.startswith("FROM ")]
    assert bases == ["FROM debian:trixie-slim AS build", "FROM scratch"]
    # A cache of the interpreter that ran the tests is not part of the checkout.
    assert sorted(
        path.name for path in (APP / "app").iterdir() if path.name != "__pycache__"
    ) == ["login.py", "page.html"]


def test_the_browser_does_not_run_as_root() -> None:
    """The image has no USER, so the app itself must drop the rights."""
    assert not [line for line in _dockerfile_lines() if line.startswith("USER ")]
    source = (APP / "app" / "login.py").read_text(encoding="utf-8")
    assert 'pwd.getpwnam("nobody")' in source
    assert '"user": account.pw_uid' in source


def test_the_page_has_a_text_for_every_reason() -> None:
    """What the user reads is in the page; Python only names the reason."""
    source = (APP / "app" / "login.py").read_text(encoding="utf-8")
    page = (APP / "app" / "page.html").read_text(encoding="utf-8")

    def texts(name: str) -> set[str]:
        block = page.split(f"const {name} = {{\n", 1)[1].split("\n};", 1)[0]
        return {line.split(":", 1)[0].strip() for line in block.splitlines()}

    failures = r'(?:LoginFailed\(|"failed": |data-failed=)\s*f?"([^"]*)"'
    reasons = r'(?:\bwhy(?:: [^=\n]+)? = |\breturn .+, )f?"([^"]*)"\n'
    assert set(re.findall(failures, source)) == texts("failures")
    assert set(re.findall(reasons, source)) == texts("withoutVersions")
    assert (
        source.count("LoginFailed(") == len(re.findall(r'LoginFailed\("', source)) + 1
    )


def _build_digest() -> str:
    digest = hashlib.sha256()
    for name in DIGEST_INPUTS:
        data = (APP / name).read_bytes()
        if name == "config.yaml":
            data = b"\n".join(
                line for line in data.split(b"\n") if not line.startswith(b"version:")
            )
        digest.update(name.encode() + b"\0" + data + b"\0")
    return digest.hexdigest()


def test_build_inputs_are_paired_with_the_version() -> None:
    version = _config()["version"]
    assert version in PINNED_BUILD_DIGESTS, (
        f"version {version} has no pinned digest; ask the maintainer for the version"
    )
    assert PINNED_BUILD_DIGESTS[version] == _build_digest(), (
        "a build input changed without a new app version; ask the maintainer for a "
        f"new version and pair it with digest {_build_digest()}"
    )
