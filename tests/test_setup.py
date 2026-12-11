"""Task 0 smoke test: the package imports and TLS to Binance can be verified with certifi."""
import ssl

import certifi


def test_package_imports():
    import obi  # noqa: F401


def test_certifi_context_builds():
    # python.org Python has an empty system cert folder; we always pass certifi's bundle explicitly.
    ctx = ssl.create_default_context(cafile=certifi.where())
    assert ctx.verify_mode == ssl.CERT_REQUIRED


def test_task_failure_uses_nonzero_process_exit_code():
    from obi.collector.__main__ import exit_code

    assert exit_code("duration") == 0
    assert exit_code("disk_low") == 0
    assert exit_code("task_failed:flusher") == 1
