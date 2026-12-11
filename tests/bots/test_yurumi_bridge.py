"""bots.yurumi_bridge — mão reversa: entrega bot-mode vira delegação no Yurumi.

ITEM C (Samuel, 11/12/2026): o runner filho de cada entrega
(``bots.dm_delivery --run-delivery``) registra a delegação no mailbox A2A do
Yurumi, fail-open. O sweep (delegacao_sweep) converte em tarefa do ledger do
destinatário — fica UMA lista só.

Provas aqui:
- ordem de candidatos do CLI (YURUMI_BIN > tool dir da uv > repo via venv >
  which > shim de ~/.local/bin — este último por causa do runner que
  sobrescreveu o shim com código velho, medido 11/12);
- target = ``-p <nome>`` do argv (fallback: basename do profile_home);
- sender a partir do author (``bot:x`` -> ``x``);
- dedupe por delivery_id no contexto das pendentes;
- o hook está ligado no topo de ``_run_delivery`` (varredura AST — o runner é
  processo filho, então basta o arquivo estar no disco, sem reload);
- fail-open: sem CLI, exceção no subprocess, conteúdo ilegível — nada levanta.
"""
from __future__ import annotations

import ast
import json
import subprocess
from pathlib import Path

import pytest

from bots import yurumi_bridge as yb

WS = Path(__file__).resolve().parents[2]


class _Fake:
    def __init__(self, cmds, respostas=None):
        self.cmds = cmds
        self.respostas = respostas or {}

    def __call__(self, cmd, **kw):
        self.cmds.append(list(cmd))
        padrao = self.respostas.get("*", {"returncode": 0, "stdout": "{}"})
        for chave, resp in self.respostas.items():
            if chave != "*" and any(chave in c for c in cmd):
                padrao = resp
                break
        return subprocess.CompletedProcess(cmd, padrao["returncode"],
                                           padrao["stdout"], padrao.get("stderr", ""))


@pytest.fixture(autouse=True)
def _fresh_cache(monkeypatch):
    monkeypatch.setattr(yb, "_cmd_cache", "")
    monkeypatch.delenv("YURUMI_BIN", raising=False)
    monkeypatch.delenv("YURUMI_CMD", raising=False)


# ── ordem de candidatos ──────────────────────────────────────────────────────

def test_cmd_prefere_yurumi_bin(monkeypatch, tmp_path):
    bin_ = tmp_path / "yurumi"
    bin_.write_text("#!/bin/sh\n")
    monkeypatch.setenv("YURUMI_BIN", str(bin_))
    assert yb.yurumi_cmd() == [str(bin_)]


def test_cmd_prefere_tool_dir_sobre_shim_local(monkeypatch, tmp_path):
    """O runner sobrescreveu ~/.local/bin/yurumi com shim velho (11/12)."""
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("YURUMI_REPO", str(tmp_path / "sem-repo"))
    monkeypatch.setattr("shutil.which", lambda n: None)
    tool_bin = tmp_path / ".local/share/uv/tools/yurumi-agent-memory/bin/yurumi"
    tool_bin.parent.mkdir(parents=True)
    tool_bin.write_text("#!/bin/sh\n")
    shim = tmp_path / ".local/bin/yurumi"
    shim.parent.mkdir(parents=True)
    shim.write_text("#!/usr/bin/python\n")
    assert yb.yurumi_cmd() == [str(tool_bin)]


def test_cmd_forma_repo_quando_so_ha_repo(monkeypatch, tmp_path):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setattr("shutil.which", lambda n: None if n == "yurumi" else "/usr/bin/python3")
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / "cli.py").write_text("# cli\n")
    monkeypatch.setenv("YURUMI_REPO", str(repo))
    monkeypatch.setenv("YURUMI_PYTHON", "/usr/bin/python3")
    assert yb.yurumi_cmd() == ["/usr/bin/python3", str(repo / "cli.py")]


def test_cmd_shim_local_ultimo_recurso(monkeypatch, tmp_path):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("YURUMI_REPO", str(tmp_path / "sem-repo"))
    monkeypatch.setattr("shutil.which", lambda n: None)
    shim = tmp_path / ".local/bin/yurumi"
    shim.parent.mkdir(parents=True)
    shim.write_text("#!/bin/sh\n")
    assert yb.yurumi_cmd() == [str(shim)]


def test_cmd_none_sem_nada(monkeypatch, tmp_path):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("YURUMI_REPO", str(tmp_path / "sem-repo"))
    monkeypatch.setattr("shutil.which", lambda n: None)
    assert yb.yurumi_cmd() is None


# ── parsing de alvo/remetente ─────────────────────────────────────────────────

def test_target_pelo_argv_p():
    argv = ["/x/hermes", "-p", "Arachne", "chat", "--in", "~", "-q", "oi"]
    assert yb._target_profile(argv, None) == "arachne"


def test_target_pelo_profile_home():
    assert yb._target_profile(["/x/hermes", "chat"], Path("/h/.hermes/profiles/midia")) == "midia"


def test_target_none():
    assert yb._target_profile(["/x/hermes", "chat"], None) is None


def test_sender_author_bot():
    assert yb._sender({"id": "bot:default", "name": "default", "is_bot": True}) == "default"
    assert yb._sender({"id": "bot:arachne"}) == "arachne"
    assert yb._sender(None) == "hermes"
    assert yb._sender({}) == "hermes"


# ── registrar_delegacao ──────────────────────────────────────────────────────

def _dm(tmp_path, texto="Mensagem de default: consertar o crawler"):
    p = tmp_path / "dm-123.txt"
    p.write_text(texto, encoding="utf-8")
    return str(p)


def test_registrar_chama_delegate_add(monkeypatch, tmp_path):
    bin_ = tmp_path / "yurumi"
    bin_.write_text("#!/bin/sh\n")
    monkeypatch.setenv("YURUMI_BIN", str(bin_))
    fake = _Fake([], respostas={
        "gestao": {"returncode": 0, "stdout": json.dumps({"destino": "arachne"})},
        "list": {"returncode": 0, "stdout": json.dumps({"delegacoes": []})},
        "*": {"returncode": 0, "stdout": '{"id": "abc123"}'},
    })
    monkeypatch.setattr(subprocess, "run", fake)
    dm = _dm(tmp_path)
    r = yb.registrar_delegacao(["hermes", "-p", "hermes-arachne", "chat"], dm,
                               author={"id": "bot:default", "name": "default"})
    assert r and r["ok"] and r["para"] == "arachne" and r["de"] == "default", r
    add = [c for c in fake.cmds if "add" in c]
    assert add, fake.cmds
    cmd = add[0]
    assert cmd[cmd.index("add") + 1] == "arachne"
    assert "consertar o crawler" in cmd[cmd.index("add") + 2]
    assert cmd[cmd.index("--de") + 1] == "default"
    assert "delivery_id=" in cmd[cmd.index("--contexto") + 1]


def test_registrar_dedupe_por_delivery_id(monkeypatch, tmp_path):
    bin_ = tmp_path / "yurumi"
    bin_.write_text("#!/bin/sh\n")
    monkeypatch.setenv("YURUMI_BIN", str(bin_))
    dm = _dm(tmp_path)
    did = yb._delivery_id(dm)
    fake = _Fake([], respostas={
        "gestao": {"returncode": 0, "stdout": json.dumps({"destino": "arachne"})},
        "list": {"returncode": 0, "stdout": json.dumps(
            {"delegacoes": [{"id": "x", "contexto": f"delivery_id={did} | origem=bot-mode"}]})},
    })
    monkeypatch.setattr(subprocess, "run", fake)
    r = yb.registrar_delegacao(["hermes", "-p", "arachne", "chat"], dm,
                               author={"id": "bot:default"})
    assert r and r.get("duplicada"), r
    assert not [c for c in fake.cmds if "add" in c], "não deve criar duplicada"


def test_registrar_fail_open_sem_cli(monkeypatch, tmp_path):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("YURUMI_REPO", str(tmp_path / "nada"))
    monkeypatch.setattr("shutil.which", lambda n: None)
    monkeypatch.setattr(subprocess, "run",
                        lambda *a, **k: (_ for _ in ()).throw(AssertionError("nao chama")))
    dm = _dm(tmp_path)
    assert yb.registrar_delegacao(["hermes", "-p", "arachne", "chat"], dm) is None


def test_registrar_fail_open_sem_alvo(monkeypatch, tmp_path):
    dm = _dm(tmp_path)
    assert yb.registrar_delegacao(["hermes", "chat"], dm) is None


def test_registrar_fail_open_na_excecao(monkeypatch, tmp_path):
    bin_ = tmp_path / "yurumi"
    bin_.write_text("#!/bin/sh\n")
    monkeypatch.setenv("YURUMI_BIN", str(bin_))

    def boom(*a, **k):
        raise OSError("x")
    monkeypatch.setattr(subprocess, "run", boom)
    dm = _dm(tmp_path)
    assert yb.registrar_delegacao(["hermes", "-p", "arachne", "chat"], dm) is None


def test_kill_switch_env_desliga(monkeypatch, tmp_path):
    bin_ = tmp_path / "yurumi"
    bin_.write_text("#!/bin/sh\n")
    monkeypatch.setenv("YURUMI_BIN", str(bin_))
    monkeypatch.setenv("HERMES_YURUMI_BRIDGE", "0")
    monkeypatch.setattr(subprocess, "run",
                        lambda *a, **k: (_ for _ in ()).throw(AssertionError("nao chama")))
    dm = _dm(tmp_path)
    assert yb.registrar_delegacao(["hermes", "-p", "arachne", "chat"], dm) is None


def test_registrar_trunca_tarefa_longa(monkeypatch, tmp_path):
    bin_ = tmp_path / "yurumi"
    bin_.write_text("#!/bin/sh\n")
    monkeypatch.setenv("YURUMI_BIN", str(bin_))
    fake = _Fake([], respostas={
        "gestao": {"returncode": 0, "stdout": json.dumps({"destino": "arachne"})},
        "list": {"returncode": 0, "stdout": json.dumps({"delegacoes": []})},
        "*": {"returncode": 0, "stdout": "{}"},
    })
    monkeypatch.setattr(subprocess, "run", fake)
    dm = _dm(tmp_path, "x" * 5000)
    yb.registrar_delegacao(["hermes", "-p", "arachne", "chat"], dm)
    add = [c for c in fake.cmds if "add" in c][0]
    tarefa = add[add.index("add") + 2]
    assert len(tarefa) <= yb._TAREFA_MAX


# ── o hook está ligado no runner ────────────────────────────────────────────

def test_run_delivery_chama_a_ponte():
    """Varredura AST: o topo de _run_delivery chama yurumi_bridge.registrar_delegacao.

    O runner é processo filho (arquivo lido do disco a cada entrega), então o
    hook entra em vigor sem reload do gateway.
    """
    src = (WS / "bots" / "dm_delivery.py").read_text(encoding="utf-8")
    arvore = ast.parse(src)
    func = next(n for n in ast.walk(arvore)
                if isinstance(n, ast.FunctionDef) and n.name == "_run_delivery")
    fonte = ast.get_source_segment(src, func) or ""
    assert "yurumi_bridge" in fonte and "registrar_delegacao" in fonte, \
        "hook ausente no topo de _run_delivery"
    # e está ANTES da admissão live (primeiro bloco try do corpo)
    idx_bridge = fonte.index("yurumi_bridge")
    idx_live = fonte.index("_admit_live_dm")
    assert idx_bridge < idx_live, "a ponte deve rodar antes da admissão live"
