"""Issue #289: application images stay readable after the UID/GID 10001 drop.

Builds all four application images from a temporary build context whose
copied runtime sources are deliberately restrictive (regular files 0600) and
then proves the UID/GID 10001 runtime process can import and read them. The
temporary context is derived from ``git archive HEAD`` with the fixed
Dockerfiles under test overlaid, so the live checkout is never mutated.

Requires a running Docker daemon; skips otherwise. A skipped test is not
acceptance evidence (see the Issue #289 report).
"""

from __future__ import annotations

import shutil
import subprocess
import uuid
from pathlib import Path

import pytest

pytestmark = pytest.mark.container_runtime

REPO_ROOT = Path(__file__).resolve().parents[1]

APP_USER = "10001:10001"

SERVICES = {
    "orchestrator": {
        "dockerfile": "services/orchestrator/Dockerfile",
        "roots": ["/app/contracts", "/app/src"],
        "files": [
            "/app/contracts/agent_contracts/__init__.py",
            "/app/src/orchestrator/presentation/api.py",
            "/app/src/orchestrator/presentation/index.html",
        ],
        "python": (
            "import agent_contracts; "
            "import orchestrator.presentation.api; "
            "open('/app/src/orchestrator/presentation/index.html', 'rb').read(1)"
        ),
    },
    "worker": {
        "dockerfile": "services/worker/Dockerfile",
        "roots": ["/app/contracts", "/app/policy", "/app/infrastructure", "/app/src"],
        "files": [
            "/app/contracts/agent_contracts/__init__.py",
            "/app/src/worker/main.py",
        ],
        "python": "import agent_contracts; import agent_policy; "
        "import agent_infrastructure; import worker.main",
    },
    "research_agent": {
        "dockerfile": "services/research_agent/Dockerfile",
        "roots": ["/app/contracts", "/app/policy", "/app/infrastructure", "/app/src"],
        "files": [
            "/app/contracts/agent_contracts/__init__.py",
            "/app/src/research_agent/main.py",
        ],
        "python": "import agent_contracts; import agent_policy; "
        "import agent_infrastructure; import research_agent.main",
    },
    "analysis_agent": {
        "dockerfile": "services/analysis_agent/Dockerfile",
        "roots": ["/app/contracts", "/app/infrastructure", "/app/src"],
        "files": [
            "/app/contracts/agent_contracts/__init__.py",
            "/app/src/analysis_agent/main.py",
        ],
        "python": "import agent_contracts; import agent_infrastructure; "
        "import analysis_agent.main",
    },
}

# Runtime source trees copied into the images. Only these trees are made
# restrictive: they are exactly what the Dockerfiles COPY into the image.
RESTRICTED_SOURCE_ROOTS = (
    "packages/contracts/src",
    "packages/policy/src",
    "packages/infrastructure/src",
    "services/orchestrator/src",
    "services/worker/src",
    "services/research_agent/src",
    "services/analysis_agent/src",
)


def _require_docker() -> None:
    if shutil.which("docker") is None:
        pytest.skip("container-runtime regression requires the Docker CLI")
    info = subprocess.run(
        ["docker", "info"],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )
    if info.returncode != 0:
        pytest.skip("container-runtime regression requires a running Docker daemon")


def _prepare_restrictive_context(context: Path) -> None:
    archive = subprocess.run(
        ["git", "-C", str(REPO_ROOT), "archive", "HEAD"],
        check=False,
        capture_output=True,
        timeout=120,
    )
    assert archive.returncode == 0, archive.stderr.decode()[-2000:]
    extract = subprocess.run(
        ["tar", "-x", "-C", str(context)],
        input=archive.stdout,
        check=False,
        capture_output=True,
        timeout=120,
    )
    assert extract.returncode == 0, extract.stderr.decode()[-2000:]
    # Overlay the fixed Dockerfiles under test onto the pristine HEAD tree.
    for spec in SERVICES.values():
        (context / spec["dockerfile"]).write_bytes(
            (REPO_ROOT / spec["dockerfile"]).read_bytes()
        )
    # Simulate a hostile checkout: root-owned runtime files readable only by
    # their owner. Directories stay traversable so the daemon can consume the
    # build context; the image build itself must establish the real policy.
    for root in RESTRICTED_SOURCE_ROOTS:
        for path in (context / root).rglob("*"):
            if path.is_symlink():
                continue
            if path.is_dir():
                path.chmod(0o755)
            else:
                path.chmod(0o600)


def _build_image(context: Path, service: str, tag: str) -> None:
    # --no-cache forces each restrictive-mode build to consume the generated
    # temporary context; a warm daemon must not substitute cached layers for
    # this proof.
    completed = subprocess.run(
        [
            "docker",
            "build",
            "--no-cache",
            "-f",
            str(context / SERVICES[service]["dockerfile"]),
            "-t",
            tag,
            str(context),
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=600,
    )
    assert completed.returncode == 0, (
        f"docker build failed for {service}:\n{completed.stderr[-4000:]}"
    )


@pytest.fixture(scope="module")
def restrictive_images(
    tmp_path_factory: pytest.TempPathFactory,
) -> dict[str, str]:
    _require_docker()
    token = uuid.uuid4().hex[:12]
    tags = {service: f"issue289-{service}-{token}" for service in SERVICES}
    context = tmp_path_factory.mktemp("issue289-context") / "repo"
    context.mkdir()
    _prepare_restrictive_context(context)
    try:
        for service in SERVICES:
            _build_image(context, service, tags[service])
        yield tags
    finally:
        for tag in tags.values():
            subprocess.run(
                ["docker", "rmi", "-f", tag],
                check=False,
                capture_output=True,
                timeout=120,
            )


@pytest.mark.parametrize("service", sorted(SERVICES))
def test_restrictive_sources_stay_importable_as_app_user(
    service: str,
    restrictive_images: dict[str, str],
) -> None:
    completed = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "--user",
            APP_USER,
            "--entrypoint",
            "python",
            restrictive_images[service],
            "-c",
            SERVICES[service]["python"],
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert completed.returncode == 0, (
        f"{service} unreadable as {APP_USER}:\n{completed.stderr[-4000:]}"
    )


@pytest.mark.parametrize("service", sorted(SERVICES))
def test_runtime_trees_have_deterministic_ownership_and_modes(
    service: str,
    restrictive_images: dict[str, str],
) -> None:
    spec = SERVICES[service]
    paths = [*spec["roots"], *spec["files"]]
    completed = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "--entrypoint",
            "stat",
            restrictive_images[service],
            "-c",
            "%u %g %a %n",
            *paths,
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert completed.returncode == 0, completed.stderr[-2000:]
    lines = completed.stdout.splitlines()
    assert len(lines) == len(paths), completed.stdout
    for line, path in zip(lines, paths, strict=True):
        uid, gid, mode, _ = line.split(maxsplit=3)
        assert (uid, gid) == ("10001", "10001"), line
        expected_mode = "750" if path in spec["roots"] else "640"
        assert mode == expected_mode, line


def test_analysis_image_excludes_policy_package(
    restrictive_images: dict[str, str],
) -> None:
    tag = restrictive_images["analysis_agent"]
    absent = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "--user",
            APP_USER,
            "--entrypoint",
            "python",
            tag,
            "-c",
            "import os, sys; sys.exit(0 if not os.path.exists('/app/policy') else 1)",
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert absent.returncode == 0, "/app/policy must not exist in the analysis image"
    unimportable = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "--user",
            APP_USER,
            "--entrypoint",
            "python",
            tag,
            "-c",
            "import agent_policy",
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert unimportable.returncode != 0, "agent_policy must stay out of the analysis image"
    assert "ModuleNotFoundError" in unimportable.stderr
