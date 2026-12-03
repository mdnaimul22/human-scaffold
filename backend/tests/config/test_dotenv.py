import os
import uuid
import pytest
from src.config.dotenv import (
    discover_env_files,
    seed_env_files,
    load_dotenv,
    set_value,
    get_value,
    remove_value,
    parse_env_dict,
)
from src.config.files import write_text, read_text, delete, exists, ensure_dir


@pytest.fixture
def tmp_env_workspace():
    test_id = f"test_env_{uuid.uuid4().hex[:8]}"
    rel_dir = f"data/test_env_{test_id}"
    ensure_dir(rel_dir)
    rel_env = f"{rel_dir}/.custom_secret_1e2n3v"
    write_text(rel_env, "PORT=9000\nDEBUG=true\n# Comment line\nINVALID_LINE\n")
    yield rel_env, rel_dir
    delete(rel_dir)


def test_parse_env_dict(tmp_env_workspace: tuple[str, str]) -> None:
    rel_env, _ = tmp_env_workspace
    parsed = parse_env_dict(rel_env)
    assert parsed == {"PORT": "9000", "DEBUG": "true"}
    assert parse_env_dict("non_existent_file.env") == {}


def test_load_and_mutate_values(tmp_env_workspace: tuple[str, str]) -> None:
    rel_env, _ = tmp_env_workspace
    load_dotenv(rel_env, override=True)
    assert get_value("PORT") == "9000"
    assert get_value("DEBUG") == "true"

    set_value("NEW_VAR", "injected_val", path=rel_env)
    assert get_value("NEW_VAR") == "injected_val"
    assert "NEW_VAR=injected_val" in read_text(rel_env)

    remove_value("DEBUG", path=rel_env)
    assert get_value("DEBUG") == ""
    assert "DEBUG" not in read_text(rel_env)
    assert "DEBUG" not in os.environ


def test_discover_and_seed_env_files() -> None:
    rel_dir = f"data/test_seed_{uuid.uuid4().hex[:8]}"
    try:
        ensure_dir(rel_dir)
        write_text(f"{rel_dir}/.env.example", "BASE_KEY=from_example\n")
        write_text(f"{rel_dir}/.gitsync.example", "GIT_KEY=example_git\n")
        write_text(f"{rel_dir}/.gitsync", "GIT_KEY=existing_git\n")
        write_text(f"{rel_dir}/.system.example", "SYS_KEY=example_sys\n")
        write_text(f"{rel_dir}/.gitignore", "*.secret\n")
        write_text(f"{rel_dir}/.gitkeep", "")

        seeded = seed_env_files(rel_dir)
        assert any(p.endswith("/.env") for p in seeded)
        assert any(p.endswith("/.system") for p in seeded)
        assert not any(p.endswith("/.gitsync") for p in seeded)
        assert read_text(f"{rel_dir}/.gitsync") == "GIT_KEY=existing_git\n"

        discovered = discover_env_files(rel_dir)
        names = [os.path.basename(p) for p in discovered]
        assert names == [".env", ".gitsync", ".system"]
    finally:
        if exists(rel_dir):
            delete(rel_dir)


def test_load_dotenv_multi_file_precedence() -> None:
    rel_dir = f"data/test_prec_{uuid.uuid4().hex[:8]}"
    key_shared = f"TEST_PREC_SHARED_{uuid.uuid4().hex[:6]}"
    key_os = f"TEST_PREC_OS_{uuid.uuid4().hex[:6]}"
    try:
        ensure_dir(rel_dir)
        f1 = f"{rel_dir}/.env"
        f2 = f"{rel_dir}/.extra"
        write_text(f1, f"{key_shared}=from_base\n{key_os}=from_base\n")
        write_text(f2, f"{key_shared}=from_extra\n")

        os.environ[key_os] = "from_os"
        load_dotenv(f1, f2, override=False)
        assert os.environ[key_shared] == "from_extra"
        assert os.environ[key_os] == "from_os"

        load_dotenv(f1, f2, override=True)
        assert os.environ[key_os] == "from_base"
    finally:
        os.environ.pop(key_shared, None)
        os.environ.pop(key_os, None)
        if exists(rel_dir):
            delete(rel_dir)
