"""Tests for local authenticated-claim runtime credential bootstrap."""

from __future__ import annotations

import json
import os
import re
import shutil
import stat
import subprocess
from pathlib import Path
from unittest.mock import patch

import pytest
from orchestrator.config import Settings
from orchestrator.domain.principal import (
    validate_principal_config_registry,
    verify_token,
)

import scripts.generate_runtime_credentials as generator


def _parse_env_file(path: Path) -> dict[str, str]:
    """Helper to parse key=value lines from test env file."""
    result: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        clean = line.strip()
        if not clean or clean.startswith("#"):
            continue
        if "=" in clean:
            k, _, v = clean.partition("=")
            result[k.strip()] = v.strip()
    return result


def test_generation_when_env_missing(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    assert not env_file.exists()

    code = generator.main(argv=[], env_path=env_file)
    assert code == 0
    assert env_file.exists()

    mode = stat.S_IMODE(env_file.stat().st_mode)
    assert mode == 0o600

    content = env_file.read_text(encoding="utf-8")
    assert generator.SENTINEL_BEGIN in content
    assert generator.SENTINEL_END in content
    assert "Created .env with Tiny Agent Lab managed runtime credentials" in capsys.readouterr().out


def test_mode_0600_after_creation(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    code = generator.main(argv=[], env_path=env_file)
    assert code == 0
    assert stat.S_IMODE(env_file.stat().st_mode) == 0o600


def test_final_0600_permissions_when_appending_to_preexisting_0644_env(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("SOME_VAR=initial\n", encoding="utf-8")
    env_file.chmod(0o644)
    assert stat.S_IMODE(env_file.stat().st_mode) == 0o644

    code = generator.main(argv=[], env_path=env_file)
    assert code == 0
    assert stat.S_IMODE(env_file.stat().st_mode) == 0o600


def test_idempotent_second_default_invocation(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    code1 = generator.main(argv=[], env_path=env_file)
    assert code1 == 0
    content1 = env_file.read_text(encoding="utf-8")

    code2 = generator.main(argv=[], env_path=env_file)
    assert code2 == 0
    content2 = env_file.read_text(encoding="utf-8")

    assert content1 == content2
    assert "Existing Tiny Agent Lab managed runtime credentials valid" in capsys.readouterr().out


def test_unrelated_content_preservation(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    unrelated_header = "# Developer local configuration\nCUSTOM_PORT=9090\nLOG_LEVEL=DEBUG\n"
    env_file.write_text(unrelated_header, encoding="utf-8")

    code = generator.main(argv=[], env_path=env_file)
    assert code == 0

    content = env_file.read_text(encoding="utf-8")
    assert content.startswith(unrelated_header)
    assert generator.SENTINEL_BEGIN in content
    assert generator.SENTINEL_END in content

    parsed = _parse_env_file(env_file)
    assert parsed["CUSTOM_PORT"] == "9090"
    assert parsed["LOG_LEVEL"] == "DEBUG"
    assert parsed["TASK_DELIVERY_MODE"] == "authenticated_claim"


def test_crlf_input_handling_and_unrelated_content_preservation(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    crlf_header = "# Header\r\nUNRELATED=1\r\n"
    env_file.write_bytes(crlf_header.encode("utf-8"))

    code = generator.main(argv=[], env_path=env_file)
    assert code == 0

    content = env_file.read_text(encoding="utf-8")
    assert "UNRELATED=1" in content
    assert generator.SENTINEL_BEGIN in content
    assert generator.SENTINEL_END in content
    # Managed block should use LF
    assert f"\n{generator.SENTINEL_BEGIN}\n" in content


def test_one_valid_block_status(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    generator.main(argv=[], env_path=env_file)

    code = generator.main(argv=["--status"], env_path=env_file)
    assert code == 0
    out = capsys.readouterr().out
    assert "Runtime credentials status: valid" in out
    assert "File permissions 0600: yes" in out
    assert "TASK_DELIVERY_MODE: authenticated_claim" in out
    assert "principal-worker-1: bound_agent_id=worker-1, capabilities=['general'], active=True" in out
    assert "principal-research-1: bound_agent_id=research-agent-1, capabilities=['research'], active=True" in out
    assert "principal-research-2: bound_agent_id=research-agent-2, capabilities=['research'], active=True" in out
    assert "principal-analysis-1: bound_agent_id=analysis-agent-1, capabilities=['analysis'], active=True" in out


def test_status_on_absent_block_when_file_missing(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    code = generator.main(argv=["--status"], env_path=env_file)
    assert code == 0
    out = capsys.readouterr().out
    assert "Runtime credentials status: absent (.env file does not exist)" in out


def test_status_on_absent_block_when_file_exists_without_block(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("UNRELATED_SETTING=foo\n", encoding="utf-8")
    code = generator.main(argv=["--status"], env_path=env_file)
    assert code == 0
    out = capsys.readouterr().out
    assert "Runtime credentials status: absent (no managed block in .env)" in out


def test_status_on_invalid_block(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        f"{generator.SENTINEL_BEGIN}\nTASK_DELIVERY_MODE=invalid_mode\n{generator.SENTINEL_END}\n",
        encoding="utf-8",
    )
    code = generator.main(argv=["--status"], env_path=env_file)
    assert code == 1
    out = capsys.readouterr().out
    assert "Runtime credentials status: invalid" in out


def test_explicit_successful_rotation(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    generator.main(argv=[], env_path=env_file)
    parsed1 = _parse_env_file(env_file)

    code = generator.main(argv=["--rotate"], env_path=env_file)
    assert code == 0
    assert "Rotated Tiny Agent Lab managed runtime credentials in .env" in capsys.readouterr().out

    parsed2 = _parse_env_file(env_file)
    assert parsed1["RUNTIME_CREDENTIAL_PEPPER"] != parsed2["RUNTIME_CREDENTIAL_PEPPER"]
    assert parsed1["ASSIGNMENT_PROOF_PEPPER"] != parsed2["ASSIGNMENT_PROOF_PEPPER"]
    assert parsed1["RUNTIME_TOKEN_RESEARCH_1"] != parsed2["RUNTIME_TOKEN_RESEARCH_1"]
    assert parsed1["RUNTIME_TOKEN_RESEARCH_2"] != parsed2["RUNTIME_TOKEN_RESEARCH_2"]
    assert parsed1["RUNTIME_TOKEN_ANALYSIS_1"] != parsed2["RUNTIME_TOKEN_ANALYSIS_1"]
    assert parsed1["RUNTIME_TOKEN_WORKER"] != parsed2["RUNTIME_TOKEN_WORKER"]


def test_successful_rotate_over_internally_corrupt_unambiguous_block(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        f"{generator.SENTINEL_BEGIN}\nCORRUPT_KEY=corrupt_val\n{generator.SENTINEL_END}\n",
        encoding="utf-8",
    )
    code = generator.main(argv=["--rotate"], env_path=env_file)
    assert code == 0
    assert "Rotated Tiny Agent Lab managed runtime credentials in .env" in capsys.readouterr().out

    # Status should now be completely valid
    code_status = generator.main(argv=["--status"], env_path=env_file)
    assert code_status == 0


def test_rotate_fails_when_no_block_exists(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("UNRELATED_SETTING=1\n", encoding="utf-8")
    code = generator.main(argv=["--rotate"], env_path=env_file)
    assert code != 0
    err = capsys.readouterr().err
    assert "Cannot rotate: no existing managed credentials found" in err


def test_remove_fails_when_no_block_exists(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("UNRELATED_SETTING=1\n", encoding="utf-8")
    code = generator.main(argv=["--remove"], env_path=env_file)
    assert code != 0
    err = capsys.readouterr().err
    assert "Cannot remove runtime credentials: no managed block found" in err


def test_successful_removal_preserving_unrelated_content(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    unrelated_top = "# Top configuration\nAPP_NAME=test-app\n"
    unrelated_bottom = "OTHER_SETTING=keep-me\n"

    generator.main(argv=[], env_path=env_file)
    content_with_block = env_file.read_text(encoding="utf-8")
    env_file.write_text(unrelated_top + content_with_block + unrelated_bottom, encoding="utf-8")

    code = generator.main(argv=["--remove"], env_path=env_file)
    assert code == 0
    assert "Removed Tiny Agent Lab managed runtime credentials block from .env" in capsys.readouterr().out

    final_content = env_file.read_text(encoding="utf-8")
    assert generator.SENTINEL_BEGIN not in final_content
    assert generator.SENTINEL_END not in final_content
    assert "APP_NAME=test-app" in final_content
    assert "OTHER_SETTING=keep-me" in final_content


def test_duplicate_begin_marker_fails_closed(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        f"{generator.SENTINEL_BEGIN}\n{generator.SENTINEL_BEGIN}\n{generator.SENTINEL_END}\n",
        encoding="utf-8",
    )
    code = generator.main(argv=[], env_path=env_file)
    assert code != 0
    err = capsys.readouterr().err
    assert "duplicate BEGIN marker" in err


def test_duplicate_end_marker_fails_closed(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        f"{generator.SENTINEL_BEGIN}\n{generator.SENTINEL_END}\n{generator.SENTINEL_END}\n",
        encoding="utf-8",
    )
    code = generator.main(argv=[], env_path=env_file)
    assert code != 0
    err = capsys.readouterr().err
    assert "duplicate END marker" in err


def test_only_one_sentinel_fails_closed(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(f"{generator.SENTINEL_BEGIN}\nSOME_KEY=1\n", encoding="utf-8")
    code = generator.main(argv=[], env_path=env_file)
    assert code != 0
    err = capsys.readouterr().err
    assert "incomplete or unpaired marker" in err


def test_reversed_sentinels_fail_closed(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        f"{generator.SENTINEL_END}\nSOME_KEY=1\n{generator.SENTINEL_BEGIN}\n",
        encoding="utf-8",
    )
    code = generator.main(argv=[], env_path=env_file)
    assert code != 0
    err = capsys.readouterr().err
    assert "reversed or empty marker sequence" in err


def test_partial_block_fails_closed(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        f"{generator.SENTINEL_BEGIN}\nTASK_DELIVERY_MODE=authenticated_claim\n{generator.SENTINEL_END}\n",
        encoding="utf-8",
    )
    code = generator.main(argv=[], env_path=env_file)
    assert code != 0
    err = capsys.readouterr().err
    assert "Existing managed credentials block is invalid" in err
    assert "Missing required managed key" in err


def test_duplicate_managed_key_inside_block_fails_closed(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    generator.main(argv=[], env_path=env_file)
    content = env_file.read_text(encoding="utf-8")
    corrupt = content.replace(
        "TASK_DELIVERY_MODE=authenticated_claim",
        "TASK_DELIVERY_MODE=authenticated_claim\nTASK_DELIVERY_MODE=authenticated_claim",
    )
    env_file.write_text(corrupt, encoding="utf-8")

    code = generator.main(argv=[], env_path=env_file)
    assert code != 0
    err = capsys.readouterr().err
    assert "Duplicate key inside managed block: TASK_DELIVERY_MODE" in err


def test_unexpected_key_inside_block_fails_closed(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    generator.main(argv=[], env_path=env_file)
    content = env_file.read_text(encoding="utf-8")
    corrupt = content.replace(
        generator.SENTINEL_BEGIN,
        f"{generator.SENTINEL_BEGIN}\nUNEXPECTED_KEY=unwanted",
    )
    env_file.write_text(corrupt, encoding="utf-8")

    code = generator.main(argv=[], env_path=env_file)
    assert code != 0
    err = capsys.readouterr().err
    assert "Unexpected key inside managed block: UNEXPECTED_KEY" in err


def test_wrong_task_delivery_mode_fails_closed(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    generator.main(argv=[], env_path=env_file)
    content = env_file.read_text(encoding="utf-8")
    corrupt = content.replace("TASK_DELIVERY_MODE=authenticated_claim", "TASK_DELIVERY_MODE=legacy_push")
    env_file.write_text(corrupt, encoding="utf-8")

    code = generator.main(argv=[], env_path=env_file)
    assert code != 0
    err = capsys.readouterr().err
    assert "Invalid TASK_DELIVERY_MODE" in err


def test_export_prefixed_managed_key_inside_block_fails_closed(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    generator.main(argv=[], env_path=env_file)
    content = env_file.read_text(encoding="utf-8")
    corrupt = content.replace("TASK_DELIVERY_MODE=authenticated_claim", "export TASK_DELIVERY_MODE=authenticated_claim")
    env_file.write_text(corrupt, encoding="utf-8")

    code = generator.main(argv=[], env_path=env_file)
    assert code != 0
    err = capsys.readouterr().err
    assert "Export prefix is not allowed inside managed block" in err


def test_malformed_json_fails_closed(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    generator.main(argv=[], env_path=env_file)
    content = env_file.read_text(encoding="utf-8")
    corrupt = re.sub(r"RUNTIME_PRINCIPALS_JSON=\{.*\}", "RUNTIME_PRINCIPALS_JSON={not-valid-json", content)
    env_file.write_text(corrupt, encoding="utf-8")

    code = generator.main(argv=[], env_path=env_file)
    assert code != 0
    err = capsys.readouterr().err
    assert "RUNTIME_PRINCIPALS_JSON is not valid JSON" in err


def test_invalid_runtime_pepper_fails_closed(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    generator.main(argv=[], env_path=env_file)
    content = env_file.read_text(encoding="utf-8")
    corrupt = re.sub(r"RUNTIME_CREDENTIAL_PEPPER=.*", "RUNTIME_CREDENTIAL_PEPPER=too-short", content)
    env_file.write_text(corrupt, encoding="utf-8")

    code = generator.main(argv=[], env_path=env_file)
    assert code != 0
    err = capsys.readouterr().err
    assert "Invalid RUNTIME_CREDENTIAL_PEPPER" in err


def test_invalid_assignment_proof_pepper_fails_closed(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    generator.main(argv=[], env_path=env_file)
    content = env_file.read_text(encoding="utf-8")
    corrupt = re.sub(r"ASSIGNMENT_PROOF_PEPPER=.*", "ASSIGNMENT_PROOF_PEPPER=not-valid-base64!!!", content)
    env_file.write_text(corrupt, encoding="utf-8")

    code = generator.main(argv=[], env_path=env_file)
    assert code != 0
    err = capsys.readouterr().err
    assert "Invalid ASSIGNMENT_PROOF_PEPPER" in err


def test_both_peppers_reject_disallowed_characters_during_validation(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    generator.main(argv=[], env_path=env_file)
    content = env_file.read_text(encoding="utf-8")

    # Pepper containing quote
    corrupt_cred = content.replace("RUNTIME_CREDENTIAL_PEPPER=", 'RUNTIME_CREDENTIAL_PEPPER="quoted_pepper_123456789012345678901234567890"')
    env_file.write_text(corrupt_cred, encoding="utf-8")
    assert generator.main(argv=[], env_path=env_file) != 0
    assert "RUNTIME_CREDENTIAL_PEPPER contains disallowed characters" in capsys.readouterr().err

    # Reset
    env_file.write_text(content, encoding="utf-8")

    # Proof pepper containing dollar sign
    corrupt_proof = content.replace("ASSIGNMENT_PROOF_PEPPER=", "ASSIGNMENT_PROOF_PEPPER=dollar$sign_pepper_123456789012345678901234567890")
    env_file.write_text(corrupt_proof, encoding="utf-8")
    assert generator.main(argv=[], env_path=env_file) != 0
    assert "ASSIGNMENT_PROOF_PEPPER contains disallowed characters" in capsys.readouterr().err


def test_token_digest_mismatch_fails_closed(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    generator.main(argv=[], env_path=env_file)
    content = env_file.read_text(encoding="utf-8")
    corrupt = re.sub(r"RUNTIME_TOKEN_WORKER=.*", "RUNTIME_TOKEN_WORKER=tampered-worker-token-value-123456", content)
    env_file.write_text(corrupt, encoding="utf-8")

    code = generator.main(argv=[], env_path=env_file)
    assert code != 0
    err = capsys.readouterr().err
    assert "Token digest verification mismatch" in err


def test_stderr_nondisclosure_for_corrupted_token_digest_cases(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    generator.main(argv=[], env_path=env_file)
    parsed = _parse_env_file(env_file)
    secret_token = parsed["RUNTIME_TOKEN_WORKER"]

    content = env_file.read_text(encoding="utf-8")
    corrupt = re.sub(r"RUNTIME_TOKEN_WORKER=.*", "RUNTIME_TOKEN_WORKER=corrupt-token-secret-1234567890", content)
    env_file.write_text(corrupt, encoding="utf-8")

    code = generator.main(argv=[], env_path=env_file)
    assert code != 0
    err = capsys.readouterr().err
    assert secret_token not in err
    assert "corrupt-token-secret" not in err


def test_duplicate_token_rejection(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    generator.main(argv=[], env_path=env_file)
    content = env_file.read_text(encoding="utf-8")
    parsed = _parse_env_file(env_file)
    same_token = parsed["RUNTIME_TOKEN_RESEARCH_1"]
    corrupt = re.sub(r"RUNTIME_TOKEN_RESEARCH_2=.*", f"RUNTIME_TOKEN_RESEARCH_2={same_token}", content)
    env_file.write_text(corrupt, encoding="utf-8")

    code = generator.main(argv=[], env_path=env_file)
    assert code != 0
    err = capsys.readouterr().err
    assert "Duplicate or empty runtime token values detected" in err


def test_outside_block_conflict_refusal_for_default(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("TASK_DELIVERY_MODE=legacy_push\n", encoding="utf-8")

    code = generator.main(argv=[], env_path=env_file)
    assert code != 0
    err = capsys.readouterr().err
    assert "Conflicting managed variable(s) found outside managed block: TASK_DELIVERY_MODE" in err


def test_outside_block_conflict_refusal_for_rotate(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    generator.main(argv=[], env_path=env_file)
    # Add outside conflict
    with env_file.open("a", encoding="utf-8") as f:
        f.write("\nRUNTIME_TOKEN_WORKER=outside_val\n")

    code = generator.main(argv=["--rotate"], env_path=env_file)
    assert code != 0
    err = capsys.readouterr().err
    assert "Conflicting managed variable(s) found outside managed block: RUNTIME_TOKEN_WORKER" in err


def test_outside_block_conflict_refusal_for_remove(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    generator.main(argv=[], env_path=env_file)
    # Add outside conflict
    with env_file.open("a", encoding="utf-8") as f:
        f.write("\nASSIGNMENT_PROOF_PEPPER=outside_val\n")

    code = generator.main(argv=["--remove"], env_path=env_file)
    assert code != 0
    err = capsys.readouterr().err
    assert "Conflicting managed variable(s) found outside managed block: ASSIGNMENT_PROOF_PEPPER" in err


def test_outside_block_conflict_reporting_for_status(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    generator.main(argv=[], env_path=env_file)
    with env_file.open("a", encoding="utf-8") as f:
        f.write("\nRUNTIME_CREDENTIAL_PEPPER=outside_val\n")

    code = generator.main(argv=["--status"], env_path=env_file)
    assert code == 1
    out = capsys.readouterr().out
    assert "Runtime credentials status: invalid (conflicting variables outside block: RUNTIME_CREDENTIAL_PEPPER)" in out


def test_malformed_spaced_outside_block_definitions_detected_safely(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("RUNTIME_TOKEN_WORKER : = some_val\n", encoding="utf-8")

    code = generator.main(argv=[], env_path=env_file)
    assert code != 0
    err = capsys.readouterr().err
    assert "Conflicting managed variable(s) found outside managed block: RUNTIME_TOKEN_WORKER" in err
    assert "some_val" not in err


def test_byte_identical_no_write_behavior_on_failure(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    corrupt_content = f"{generator.SENTINEL_BEGIN}\nCORRUPT=1\n{generator.SENTINEL_END}\n"
    env_file.write_text(corrupt_content, encoding="utf-8")
    before_bytes = env_file.read_bytes()

    code = generator.main(argv=[], env_path=env_file)
    assert code != 0
    after_bytes = env_file.read_bytes()
    assert before_bytes == after_bytes


def test_symlink_refusal(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    real_target = tmp_path / "real.env"
    real_target.write_text("SOME_VAR=1\n", encoding="utf-8")
    symlink_file = tmp_path / ".env"
    symlink_file.symlink_to(real_target)

    code = generator.main(argv=[], env_path=symlink_file)
    assert code != 0
    err = capsys.readouterr().err
    assert "Refusing to operate on symbolic link" in err


def test_directory_target_rejection(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    dir_target = tmp_path / "env_as_dir"
    dir_target.mkdir()

    code = generator.main(argv=[], env_path=dir_target)
    assert code != 0
    err = capsys.readouterr().err
    assert "Target path is a directory, not a regular file" in err


def test_fifo_special_file_rejection(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    if not hasattr(os, "mkfifo"):
        pytest.skip("mkfifo not supported on this platform")

    fifo_target = tmp_path / "env_fifo"
    try:
        os.mkfifo(fifo_target)
    except OSError:
        pytest.skip("Cannot create FIFO in this environment")

    code = generator.main(argv=[], env_path=fifo_target)
    assert code != 0
    err = capsys.readouterr().err
    assert "Target path is an unsupported special file" in err


def test_undecodable_target_rejection(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    env_file.write_bytes(b"\x80\xff\xfe\x00\x01\x02\x03\x04")

    code = generator.main(argv=[], env_path=env_file)
    assert code != 0
    err = capsys.readouterr().err
    assert "non-UTF-8 undecodable content" in err


def test_os_fdopen_failure_closes_descriptor_and_cleans_temp_file(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    with patch("os.fdopen", side_effect=OSError("Simulated fdopen failure")):
        code = generator.main(argv=[], env_path=env_file)
        assert code != 0

    # Ensure no lingering temp files in tmp_path
    temp_files = list(tmp_path.glob(f".{env_file.name}.*"))
    assert len(temp_files) == 0


def test_status_nondisclosure(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / ".env"
    generator.main(argv=[], env_path=env_file)
    parsed = _parse_env_file(env_file)

    capsys.readouterr()  # flush
    code = generator.main(argv=["--status"], env_path=env_file)
    assert code == 0
    out = capsys.readouterr().out

    for key in (
        "RUNTIME_CREDENTIAL_PEPPER",
        "ASSIGNMENT_PROOF_PEPPER",
        "RUNTIME_TOKEN_RESEARCH_1",
        "RUNTIME_TOKEN_RESEARCH_2",
        "RUNTIME_TOKEN_ANALYSIS_1",
        "RUNTIME_TOKEN_WORKER",
    ):
        secret_val = parsed[key]
        assert secret_val not in out, f"Secret value for {key} leaked in --status output!"

    # Registry JSON must not appear in output
    assert parsed["RUNTIME_PRINCIPALS_JSON"] not in out
    # Raw token digests must not appear
    principals = json.loads(parsed["RUNTIME_PRINCIPALS_JSON"])
    for p_cfg in principals.values():
        assert p_cfg["token_digest"] not in out


def test_exact_principal_matrix_and_registry_validation(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    generator.main(argv=[], env_path=env_file)
    parsed = _parse_env_file(env_file)

    raw_principals = json.loads(parsed["RUNTIME_PRINCIPALS_JSON"])
    validated = validate_principal_config_registry(raw_principals)

    assert set(validated.keys()) == {
        "principal-worker-1",
        "principal-research-1",
        "principal-research-2",
        "principal-analysis-1",
    }
    assert validated["principal-worker-1"]["bound_agent_id"] == "worker-1"
    assert validated["principal-worker-1"]["authorized_capabilities"] == ("general",)
    assert validated["principal-worker-1"]["active"] is True

    assert validated["principal-research-1"]["bound_agent_id"] == "research-agent-1"
    assert validated["principal-research-1"]["authorized_capabilities"] == ("research",)
    assert validated["principal-research-1"]["active"] is True

    assert validated["principal-research-2"]["bound_agent_id"] == "research-agent-2"
    assert validated["principal-research-2"]["authorized_capabilities"] == ("research",)
    assert validated["principal-research-2"]["active"] is True

    assert validated["principal-analysis-1"]["bound_agent_id"] == "analysis-agent-1"
    assert validated["principal-analysis-1"]["authorized_capabilities"] == ("analysis",)
    assert validated["principal-analysis-1"]["active"] is True


def test_verify_token_round_trip(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    generator.main(argv=[], env_path=env_file)
    parsed = _parse_env_file(env_file)

    pepper = parsed["RUNTIME_CREDENTIAL_PEPPER"]
    principals = json.loads(parsed["RUNTIME_PRINCIPALS_JSON"])

    assert verify_token(
        parsed["RUNTIME_TOKEN_WORKER"],
        pepper,
        principals["principal-worker-1"]["token_digest"],
    ) is True
    assert verify_token(
        parsed["RUNTIME_TOKEN_RESEARCH_1"],
        pepper,
        principals["principal-research-1"]["token_digest"],
    ) is True
    assert verify_token(
        parsed["RUNTIME_TOKEN_RESEARCH_2"],
        pepper,
        principals["principal-research-2"]["token_digest"],
    ) is True
    assert verify_token(
        parsed["RUNTIME_TOKEN_ANALYSIS_1"],
        pepper,
        principals["principal-analysis-1"]["token_digest"],
    ) is True


def test_settings_from_env_loads_and_enables_authenticated_claim(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env_file = tmp_path / ".env"
    generator.main(argv=[], env_path=env_file)
    parsed = _parse_env_file(env_file)

    for k, v in parsed.items():
        monkeypatch.setenv(k, v)
    monkeypatch.setenv("REDIS_AUTH_MODE", "unauthenticated_local_test")
    for _var in ("REDIS_URL", "REDIS_USERNAME", "REDIS_PASSWORD_FILE"):
        monkeypatch.delenv(_var, raising=False)

    settings = Settings.from_env()
    assert settings.task_delivery_mode == "authenticated_claim"
    assert settings.assignment_lifecycle_configured is True
    assert settings.executable_delegation_enabled is True
    assert len(settings.runtime_principals) == 4


def test_generated_env_remains_ignored_by_git() -> None:
    git_bin = shutil.which("git")
    if not git_bin:
        pytest.skip("git not available")
    res = subprocess.run([git_bin, "check-ignore", ".env"], capture_output=True, text=True, check=False)
    assert res.returncode == 0
    assert res.stdout.strip() == ".env"


def test_compose_json_round_trip_preserves_principals_json_byte_for_byte(tmp_path: Path) -> None:
    docker_bin = shutil.which("docker")
    if not docker_bin:
        pytest.skip("Docker CLI not available")

    # Verify Docker Compose is operational in the current execution environment
    probe = subprocess.run(
        [docker_bin, "compose", "version"],
        capture_output=True,
        text=True,
        check=False,
    )
    if probe.returncode != 0:
        pytest.skip(f"Docker Compose not functional in current environment: {probe.stderr.strip()}")

    env_file = tmp_path / ".env"
    generator.main(argv=[], env_path=env_file)
    parsed = _parse_env_file(env_file)
    expected_json = parsed["RUNTIME_PRINCIPALS_JSON"]

    repo_compose = generator.REPO_ROOT / "compose.yaml"
    res = subprocess.run(
        [
            docker_bin,
            "compose",
            "-f",
            str(repo_compose),
            "--env-file",
            str(env_file),
            "config",
            "--format",
            "json",
        ],
        capture_output=True,
        text=True,
        check=False,
        # The top-level Redis secrets require TINY_AGENT_LAB_REDIS_SECRET_ROOT;
        # supply a synthetic absolute root (test-only metadata, never a secret).
        env=dict(
            os.environ,
            TINY_AGENT_LAB_REDIS_SECRET_ROOT=str(tmp_path / "synth-secret-root"),
        ),
    )
    assert res.returncode == 0, f"docker compose config failed: {res.stderr}"

    compose_data = json.loads(res.stdout)
    actual_json = compose_data["services"]["orchestrator"]["environment"]["RUNTIME_PRINCIPALS_JSON"]
    assert actual_json == expected_json
