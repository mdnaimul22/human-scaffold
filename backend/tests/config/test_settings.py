from src.config.settings import Settings


def test_settings_default_values_and_paths() -> None:
    assert Settings.PROJECT_NAME == "MyProject"
    assert type(Settings).model_fields["API_PORT"].default == 8000
    assert Settings.LOG_DIR.exists()
    assert Settings.DATA_DIR.exists()


def test_settings_environment_properties() -> None:
    settings_cls = type(Settings)
    prod_instance = settings_cls(APP_ENV="production")
    assert prod_instance.is_production is True
    assert prod_instance.is_development is False

    dev_instance = settings_cls(APP_ENV="development")
    assert dev_instance.is_production is False
    assert dev_instance.is_development is True


def test_settings_normalized_env_file_paths() -> None:
    env_files = Settings.model_config.get("env_file", ())
    as_strs = [str(f) for f in env_files]
    assert all("/env/" in f for f in as_strs)
    assert any(f.endswith("/env/.env") for f in as_strs)
    assert any(f.endswith("/env/.system") for f in as_strs)
    assert any(f.endswith("/env/.gitsync") for f in as_strs)
    assert any(f.endswith("/env/.models") for f in as_strs)
    assert any(f.endswith("/env/.tunnel") for f in as_strs)
    assert any(f.endswith("/env/.proxy") for f in as_strs)
    assert not any("1e2n3v3" in f or "1y2s3t4e5m" in f or "1t2u3n4n5e6l7" in f for f in as_strs)
