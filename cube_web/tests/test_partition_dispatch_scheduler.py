from threading import Event
from types import SimpleNamespace

import pytest

from cube_web.jobs.partition_dispatch_scheduler import (
    DispatchConfigurationError,
    build_dispatch_worker,
    drive,
    ensure_dispatch_worker_config,
    main,
)


def configured(monkeypatch):
    monkeypatch.setenv("CUBE_WEB_DURABLE_DISPATCH_WORKER", "1")
    monkeypatch.setenv("CUBE_WEB_PARTITION_EXECUTOR", "ray_job")
    monkeypatch.setenv("CUBE_WEB_RAY_JOB_ADDRESS", "http://127.0.0.1:8265")
    monkeypatch.setenv("CUBE_WEB_RAY_JOB_TIMEOUT_SECONDS", "30")
    monkeypatch.setenv("CUBE_WEB_DISPATCH_LEASE_SECONDS", "90")
    monkeypatch.setenv("CUBE_WEB_DISPATCH_MAX_ACTIVE", "1")
    monkeypatch.setenv("CUBE_WEB_DISPATCH_RECHECK_SECONDS", "5")


def test_process_requires_independent_opt_in_and_validated_time_budget(monkeypatch):
    configured(monkeypatch)
    assert ensure_dispatch_worker_config() == (1, 90, 5)
    monkeypatch.setenv("CUBE_WEB_DISPATCH_LEASE_SECONDS", "60")
    with pytest.raises(DispatchConfigurationError, match="two Ray API timeouts"):
        ensure_dispatch_worker_config()
    monkeypatch.setenv("CUBE_WEB_DURABLE_DISPATCH_WORKER", "0")
    with pytest.raises(DispatchConfigurationError, match="explicitly enabled"):
        ensure_dispatch_worker_config()


def test_once_never_waits_and_runs_at_most_one_step():
    calls = []
    assert drive(SimpleNamespace(step=lambda: calls.append(1)), once=True,
                 stopped=lambda: False, wait=lambda _: pytest.fail("unexpected wait")) == 0
    assert calls == [1]


def test_transient_step_failure_backs_off_and_cooperative_stop_does_not_do_a_second_tick():
    halt = Event()
    calls = []

    def fail():
        calls.append("step")
        raise ConnectionError("never print private endpoint or DSN")

    def wait(delay):
        calls.append(delay)
        halt.set()

    assert drive(SimpleNamespace(step=fail), once=False, stopped=halt.is_set, wait=wait) == 0
    assert calls == ["step", 1]


def test_command_refuses_to_build_worker_without_isolation_acknowledgement(monkeypatch):
    monkeypatch.setattr("cube_web.jobs.partition_dispatch_scheduler.build_dispatch_worker",
                        lambda: pytest.fail("should not construct worker"))
    with pytest.raises(SystemExit) as exc:
        main(["--once"])
    assert exc.value.code == 2


def test_explicit_addresses_are_required_even_if_dotenv_resolves_them(monkeypatch):
    configured(monkeypatch)
    monkeypatch.delenv("CUBE_WEB_POSTGRES_DSN", raising=False)
    with pytest.raises(DispatchConfigurationError, match="process environment"):
        build_dispatch_worker()
    monkeypatch.setenv("CUBE_WEB_POSTGRES_DSN", "postgresql://isolated@127.0.0.1/isolation")
    monkeypatch.setenv("CUBE_WEB_RAY_ADDRESS", "ray://other-cluster:10001")
    with pytest.raises(DispatchConfigurationError, match="uses its own cluster"):
        build_dispatch_worker()


def test_worker_refuses_minio_environment_file_fallback(monkeypatch):
    configured(monkeypatch)
    monkeypatch.setenv("CUBE_WEB_POSTGRES_DSN", "postgresql://isolated@127.0.0.1/local")
    monkeypatch.setenv("CUBE_WEB_RAY_ADDRESS", "auto")
    monkeypatch.delenv("CUBE_WEB_MINIO_ENDPOINT", raising=False)
    monkeypatch.setenv("MINIO_ENDPOINT", "127.0.0.1:9000")
    with pytest.raises(DispatchConfigurationError, match="CUBE_WEB_MINIO_ENDPOINT"):
        build_dispatch_worker()


def test_worker_binds_same_explicit_stores_and_strict_terminal_callback(monkeypatch):
    configured(monkeypatch)
    dsn = "postgresql://isolated@127.0.0.1/local"
    monkeypatch.setenv("CUBE_WEB_POSTGRES_DSN", dsn)
    monkeypatch.setenv("CUBE_WEB_RAY_ADDRESS", "auto")
    for key, value in {"ENDPOINT": "127.0.0.1:9000", "BUCKET": "isolated", "ACCESS_KEY": "fixture-key",
                       "SECRET_KEY": "fixture-secret"}.items():
        monkeypatch.setenv(f"CUBE_WEB_MINIO_{key}", value)
    module = "cube_web.jobs.partition_dispatch_scheduler"
    seen = {}

    def workflow(_service, **kwargs):
        seen.update(kwargs)
        return SimpleNamespace(reconcile_deferred_terminal=lambda _task, status: status == "STOPPED")

    monkeypatch.setattr(f"{module}.PostgresPartitionJobStore", lambda value: ("job", value))
    monkeypatch.setattr(f"{module}.OpenGaussPartitionDomainStore", lambda dsn: ("domain", dsn))
    monkeypatch.setattr(f"{module}.OpenGaussSceneRepository", lambda dsn: ("scene", dsn))
    monkeypatch.setattr(f"{module}.PartitionWorkflowService", workflow)
    monkeypatch.setattr(f"{module}.PartitionDispatcher", lambda store, ray, **kw: (store, ray, kw))
    store, ray, config = build_dispatch_worker()
    assert store == ("job", dsn) and seen["store"] is store
    assert seen["domain_store"] == ("domain", dsn)
    assert seen["scene_repository"] == ("scene", dsn)
    assert ray.address == "http://127.0.0.1:8265" and seen["ray_job_submitter"] is ray
    assert config["reconcile_terminal"]("task", "STOPPED")
    assert not config["reconcile_terminal"]("task", "RUNNING")


def test_fair_policy_is_opt_in_validated_and_passed_with_resources(monkeypatch):
    configured(monkeypatch)
    monkeypatch.setenv("CUBE_WEB_POSTGRES_DSN", "postgresql://isolated@127.0.0.1/local")
    monkeypatch.setenv("CUBE_WEB_RAY_ADDRESS", "auto")
    for key, value in {
        "ENDPOINT": "127.0.0.1:9000", "BUCKET": "isolated", "ACCESS_KEY": "fixture-key",
        "SECRET_KEY": "fixture-secret",
    }.items():
        monkeypatch.setenv(f"CUBE_WEB_MINIO_{key}", value)
    config_key = "CUBE_WEB_DISPATCH_FAIRNESS_POLICY"
    monkeypatch.setenv(config_key, '{"per_owner_limit":true}')
    with pytest.raises(DispatchConfigurationError, match=config_key):
        build_dispatch_worker()
    monkeypatch.setenv(config_key, (
        '{"per_owner_limit":2,"class_limits":{"logical":4,"entity":3},'
        '"class_soft_shares":{"logical":2},"promotion_seconds":60}'
    ))
    monkeypatch.delenv("CUBE_WEB_DISPATCH_RESOURCE_POLICY", raising=False)
    with pytest.raises(DispatchConfigurationError, match="requires CUBE_WEB_DISPATCH_RESOURCE_POLICY"):
        build_dispatch_worker()
    monkeypatch.setenv("CUBE_WEB_DISPATCH_RESOURCE_POLICY", (
        '{"capacity":{"cpu_millis":6000,"memory_mib":12288,"worker":6},'
        '"per_slot":{"cpu_millis":1000,"memory_mib":2048,"worker":1},"max_slots_per_driver":2}'
    ))
    monkeypatch.setattr(
        "cube_web.jobs.partition_dispatch_scheduler.PartitionDispatcher",
        lambda _store, _ray, **kwargs: kwargs,
    )
    active = build_dispatch_worker()
    assert active["fairness_policy"].per_owner_limit == 2
    assert active["resource_policy"].max_slots_per_driver == 2
    monkeypatch.delenv(config_key)
    assert build_dispatch_worker()["fairness_policy"] is None
