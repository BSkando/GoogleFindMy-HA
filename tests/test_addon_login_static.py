# tests/test_addon_login_static.py
"""Static guards for the Home Assistant add-on ``googlefindmy_login``.

The add-on is a thin wrapper around the integration's own ``docker-login``
helper. The Supervisor builds it locally (no ``image:``), so these guards pin
the manifest and the build inputs:

* ``config.yaml`` keeps the security-relevant settings: no published image, only
  amd64 and aarch64, manual boot, ``init: false``, Home Assistant configuration
  mapped read-only, only port ``7900/tcp`` published, no Supervisor API, no extra
  privileges, and exactly the six options of the option schema.
* The repository contains exactly two app manifests outside dot folders, this
  add-on's and that of ``googlefindmy_signin``
  (``tests/test_login_app_static.py``), so the Supervisor's recursive search
  finds no third one.
* ``requirements.txt`` is a byte-identical mirror of the integration's file, and
  the build steps of ``docker-login/Dockerfile`` reappear in the add-on
  ``Dockerfile``, so both images install the same dependencies.
* No ``build.json``/``build.yaml``: current Supervisor releases warn that the file
  is deprecated and only pass ``BUILD_FROM`` with it; the base image lives in the
  ``FROM`` line instead.
* A digest of the build inputs is paired with ``version``. Without a new version
  the Supervisor offers no update, so a changed build input that keeps the old
  version would never reach an installed add-on. The maintainer assigns versions.
* The project link in ``config.yaml`` and the repository manifest name the
  upstream repository, where the add-on is installed from.
"""

from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[1]
ADDON = ROOT / "googlefindmy_login"
INTEGRATION = ROOT / "custom_components" / "googlefindmy"
DOCKER_LOGIN_DOCKERFILE = INTEGRATION / "docker-login" / "Dockerfile"

ALLOWED_ARCH = {"amd64", "aarch64"}
OPTION_KEYS = {
    "google_email",
    "reauth",
    "debug",
    "novnc_host",
    "keyboard_layout",
    "locale",
}
FORBIDDEN_KEYS = {
    "image",
    "ingress",
    "hassio_api",
    "homeassistant_api",
    "privileged",
    "full_access",
    "host_network",
    "watchdog",
    "devices",
    "docker_api",
}

# Build inputs covered by the digest pin, in a fixed order.
DIGEST_INPUTS = ("Dockerfile", "run.sh", "requirements.txt", "config.yaml")
# Placeholder for a version paired before ``run.sh`` existed (not used any more).
DIGEST_PLACEHOLDER = "armed-together-with-run.sh"
# Version -> sha256 of the build inputs. Pair a new entry for every change; the
# maintainer assigns the version.
PINNED_BUILD_DIGESTS = {
    "0.1.0": "579edd8ca77bafc9aa380e6f433cd8423872c489735f60a0f5744e0d11fc7b7e",
    "0.1.1": "af74008cbce4d69e12114bc9d37703deb7cbc04b4932fb1061ca5d4392d20902",
    "0.1.2": "b0ac074d78ac84fb85a18498dc4ce39722e6f050a0aa705e4ba32f6fb91c1d06",
    "0.1.3": "542899707560a209dfd299f44f5c329e9de0a6dda604c23c4cbee977f34c5512",
    "0.1.4": "7fecfe1682d6041ec917589035b035403d9a7369e961da3b57b7cda4c4a666a9",
}

# Build steps of docker-login/Dockerfile that the add-on Dockerfile repeats verbatim.
MIRRORED_BUILD_STEP_PREFIXES = (
    "FROM ",
    "RUN pip3 install ",
    "&& apt-get install ",
    "&& chown -R seluser:seluser /app /data",
    "RUN cp -a /opt/bin/start-novnc.sh ",
)


def _config() -> dict[str, Any]:
    data = yaml.safe_load((ADDON / "config.yaml").read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    return data


def _stripped_lines(path: Path) -> list[str]:
    return [line.strip() for line in path.read_text(encoding="utf-8").splitlines()]


def test_repository_manifest_names_the_upstream_repository() -> None:
    data = yaml.safe_load((ROOT / "repository.yaml").read_text(encoding="utf-8"))
    assert data["name"]
    assert data["url"] == "https://github.com/BSkando/GoogleFindMy-HA"
    assert data["maintainer"]


def test_addon_config_url_names_the_upstream_repository() -> None:
    assert _config()["url"] == "https://github.com/BSkando/GoogleFindMy-HA"


def test_addon_is_built_locally_without_extra_rights() -> None:
    config = _config()
    present = FORBIDDEN_KEYS & set(config)
    assert not present, f"keys not allowed in the add-on manifest: {sorted(present)}"
    assert config.get("apparmor", True) is True


def test_addon_identity_and_stage() -> None:
    config = _config()
    assert config["slug"] == "googlefindmy_login"
    assert isinstance(config["version"], str) and config["version"]
    assert config["stage"] == "experimental"


def test_architectures_are_amd64_and_aarch64_only() -> None:
    arch = set(_config()["arch"])
    assert arch, "arch must not be empty"
    assert arch <= ALLOWED_ARCH, (
        f"unsupported architectures: {sorted(arch - ALLOWED_ARCH)}"
    )


def test_boot_is_manual_and_init_is_off() -> None:
    config = _config()
    assert config["boot"] == "manual"
    assert config.get("startup", "application") != "services"
    # The Supervisor default is ``init: true``; entrypoint.sh must stay PID 1.
    assert config["init"] is False


def test_only_ha_config_read_only_and_share_are_mapped() -> None:
    maps = {(entry["type"], entry.get("read_only", True)) for entry in _config()["map"]}
    assert maps == {("homeassistant_config", True), ("share", False)}


def test_only_the_novnc_port_is_published() -> None:
    config = _config()
    assert config["ports"] == {"7900/tcp": 7900}
    assert set(config["ports_description"]) == {"7900/tcp"}


def test_option_schema_has_exactly_the_planned_keys() -> None:
    config = _config()
    schema = config["schema"]
    assert set(schema) == OPTION_KEYS
    # Required and typed as an e-mail address: no trailing ``?``.
    assert schema["google_email"] == "email"
    assert schema["reauth"] == "bool"
    assert schema["debug"] == "bool"
    for key in ("novnc_host", "keyboard_layout", "locale"):
        assert schema[key].endswith("?"), f"{key} must be optional"
    assert set(config["options"]) <= OPTION_KEYS


def test_translations_describe_every_option() -> None:
    data = yaml.safe_load(
        (ADDON / "translations" / "en.yaml").read_text(encoding="utf-8")
    )
    assert set(data["configuration"]) == OPTION_KEYS
    for key, entry in data["configuration"].items():
        assert entry["name"] and entry["description"], key


def test_repository_has_exactly_two_app_manifests() -> None:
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
        if (ADDON / name).exists()
    ]
    assert not leftovers, f"deprecated build file present: {leftovers}"


def test_requirements_mirror_the_integration_file() -> None:
    mirror = hashlib.sha256((ADDON / "requirements.txt").read_bytes()).hexdigest()
    original = hashlib.sha256(
        (INTEGRATION / "requirements.txt").read_bytes()
    ).hexdigest()
    assert mirror == original, (
        "googlefindmy_login/requirements.txt differs from "
        "custom_components/googlefindmy/requirements.txt; copy it again"
    )


def test_build_steps_mirror_the_docker_login_image() -> None:
    source = _stripped_lines(DOCKER_LOGIN_DOCKERFILE)
    addon = _stripped_lines(ADDON / "Dockerfile")
    for prefix in MIRRORED_BUILD_STEP_PREFIXES:
        matches = [line for line in source if line.startswith(prefix)]
        assert len(matches) == 1, (
            f"{prefix!r} occurs {len(matches)} times in docker-login"
        )
        assert matches[0] in addon, f"add-on Dockerfile lacks: {matches[0]}"


def test_dockerfile_starts_the_wrapper_as_seluser() -> None:
    lines = _stripped_lines(ADDON / "Dockerfile")
    assert "COPY --chmod=0755 run.sh /opt/bin/gfmy-addon-run.sh" in lines
    assert 'ENTRYPOINT ["/opt/bin/gfmy-addon-run.sh"]' in lines
    users = [line for line in lines if line.startswith("USER ")]
    assert users[-1] == "USER seluser"
    # entrypoint.sh and start-novnc.sh come from the installed integration at run time.
    copies = [line for line in lines if line.startswith("COPY ")]
    assert not [
        line for line in copies if "entrypoint.sh" in line or "start-novnc" in line
    ]


def _build_digest() -> str:
    digest = hashlib.sha256()
    for name in DIGEST_INPUTS:
        data = (ADDON / name).read_bytes()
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
    pinned = PINNED_BUILD_DIGESTS[version]
    if not (ADDON / "run.sh").exists():
        assert pinned == DIGEST_PLACEHOLDER
        return
    assert pinned != DIGEST_PLACEHOLDER, (
        f"run.sh exists: pin version {version} to digest {_build_digest()}"
    )
    assert pinned == _build_digest(), (
        "a build input changed without a new add-on version; ask the maintainer for a "
        f"new version and pair it with digest {_build_digest()}"
    )
