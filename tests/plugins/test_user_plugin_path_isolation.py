"""Regression coverage: loading a ``$HERMES_HOME/plugins`` provider plugin must
NOT put the plugins root on ``sys.path`` and must not replace a real package.

Defect measured on 12/12/2026 in the live multiplex gateway: the user plugin
directory ``~/.hermes/plugins/google`` became importable as the top-level module
``google``, shadowing the real package distributed in ``site-packages``. Every
dependent (``qdrant_client``, ``google.auth``, ``protobuf``) then died with
``No module named 'google.protobuf'`` during gateway boot.

The user-plugin loader (``providers._import_user_module`` and
``providers.plugin_reload.import_into_layer``) imports each plugin through
``importlib.util.spec_from_file_location`` under a synthetic module name, so no
``sys.path`` entry is required. These tests pin that contract: loading a plugin
whose directory is named after a real installed package must leave the real
package importable and the plugins root off ``sys.path``.

The live cure for the installed ``google`` plugin lives in
``~/.hermes/plugins/google/__init__.py`` and is covered by
``~/.hermes/plugins/google/tests/test_google_plugin.py``.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[2]

_CHILD = """\
import json, os, pathlib, sys
out = {}
plugins_root, pkg = sys.argv[1], sys.argv[2]
plugin_dir = pathlib.Path(plugins_root) / pkg
pkg_mod = __import__(pkg)                      # the REAL package, first
out["real_file"] = getattr(pkg_mod, "__file__", None)
import providers
providers._import_user_module(plugin_dir, "user", "_hermes_user_provider_probe")
out["synthetic_loaded"] = "_hermes_user_provider_probe" in sys.modules
out["plugins_root_in_syspath"] = [p for p in sys.path if p == plugins_root]
after = sys.modules.get(pkg)
out["pkg_file_after_load"] = getattr(after, "__file__", None)
print(json.dumps(out))
"""


def _installed_package_name() -> str | None:
    """A package that really exists in THIS interpreter's site-packages.

    Read from the interpreter's own ``sys.prefix`` (never ``$HERMES_HOME``), so
    the probe shadows a real dependency and not a repository directory.
    """
    version = f"python{sys.version_info.major}.{sys.version_info.minor}"
    site = Path(sys.prefix) / "lib" / version / "site-packages"
    if not site.is_dir():
        site = next((Path(p) for p in sys.path if p.endswith("site-packages")), site)
    for candidate in ("yaml", "httpx", "rich"):
        if (site / candidate).is_dir():
            return candidate
    return None


def test_user_plugin_named_like_a_real_package_does_not_shadow_it(tmp_path):
    """Importing a user plugin must leave ``$HERMES_HOME/plugins`` off ``sys.path``."""
    pkg = _installed_package_name()
    if pkg is None:
        # No third-party package to shadow: the contract cannot be exercised here.
        return

    hermes_home = tmp_path / ".hermes"
    plugin_dir = hermes_home / "plugins" / pkg
    plugin_dir.mkdir(parents=True)
    (plugin_dir / "__init__.py").write_text("PROBE = 'user plugin loaded'\n", encoding="utf-8")

    env = {
        "HOME": str(tmp_path),
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HERMES_HOME": str(hermes_home),
        "PYTHONPATH": str(REPO_ROOT),
        "PYTHONDONTWRITEBYTECODE": "1",
    }

    proc = subprocess.run(
        [sys.executable, "-c", _CHILD, str(hermes_home / "plugins"), pkg],
        cwd=str(REPO_ROOT),
        env=env,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=180,
        check=False,
    )
    assert proc.returncode == 0, f"child died:\n{proc.stdout}\n{proc.stderr}"
    lines = [ln for ln in proc.stdout.strip().splitlines() if ln.startswith("{")]
    assert lines, f"no JSON from child:\n{proc.stdout}\n{proc.stderr}"
    out = json.loads(lines[-1])

    # the plugin really loaded (the probe is not vacuous)
    assert out["synthetic_loaded"] is True, out
    # ... and the plugins root stayed OFF sys.path: that entry is what shadows
    assert out["plugins_root_in_syspath"] == [], out
    # so the real package kept its module identity after the load
    assert out["pkg_file_after_load"] == out["real_file"], out
