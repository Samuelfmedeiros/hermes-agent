"""yurumi_bridge.py — mão reversa: delegação nascida no Hermes registra no Yurumi.

ITEM C da integração multiagente (Samuel, 11/12/2026): até aqui a ponte era de
mão única (Yurumi -> ledger Hermes via delegacao_sweep). Toda entrega bot-mode
(``hermes -p <perfil> chat`` disparada por ``bots.dm_delivery``) passava fora da
lista única. Agora o runner filho de cada entrega registra a delegação no
mailbox A2A do Yurumi (``yurumi delegate add``), e o sweep trata como qualquer
outra.

POR QUE NESTE ARQUIVO E NÃO EM ~/.hermes/scripts: o runner é spawnado com o
interpreter do workspace e o launcher roda isolado (``-I``, PYTHONPATH limpo),
então importar ``agentes_cliente`` seria frágil. A ordem de candidatos do CLI
fica aqui espelhada (mesma ordem, comentada lá e cá): YURUMI_BIN > YURUMI_CMD
> tool dir da uv > cli.py do repo via venv da tool > which > ~/.local/bin
(último recurso — o runner sobrescreveu esse shim com código velho, medido
11/12).

TUDO fail-open: se o Yurumi não estiver no ar, a entrega segue normal — a
ponte nunca bloqueia o caminho crítico.

Stdlib only (o runner boota antes de qualquer import do Hermes).
"""
from __future__ import annotations

import json
import os
import shlex
import shutil
import subprocess
from pathlib import Path

_TAREFA_MAX = 400
_CTX_MAX = 1200
_TIMEOUT_S = 30
_cmd_cache: list[str] | None | str = ""


def _home() -> Path:
    return Path(os.environ.get("HOME", str(Path.home())))


def _tool_dir() -> Path:
    return _home() / ".local" / "share" / "uv" / "tools" / "yurumi-agent-memory"


def yurumi_cmd() -> list[str] | None:
    """Prefixo de comando do CLI do Yurumi, cacheado por processo."""
    global _cmd_cache
    if _cmd_cache != "":
        return _cmd_cache
    cand: list[str] | None = None
    env_bin = os.environ.get("YURUMI_BIN", "").strip()
    if env_bin and os.path.isfile(env_bin):
        cand = [env_bin]
    elif os.environ.get("YURUMI_CMD", "").strip():
        cand = shlex.split(os.environ["YURUMI_CMD"])
    else:
        tool_bin = _tool_dir() / "bin" / "yurumi"
        if tool_bin.is_file():
            cand = [str(tool_bin)]
        else:
            repo = Path(os.environ.get(
                "YURUMI_REPO", str(_home() / "repos" / "yurumi-agent-memory")))
            cli_py = repo / "cli.py"
            py = os.environ.get("YURUMI_PYTHON", "").strip() or str(
                _tool_dir() / "bin" / "python")
            if cli_py.is_file():
                if not os.path.isfile(py):
                    py = shutil.which("python3") or "python3"
                cand = [py, str(cli_py)]
            else:
                w = shutil.which("yurumi")
                if w:
                    cand = [w]
                else:
                    local = _home() / ".local" / "bin" / "yurumi"
                    if local.is_file():
                        cand = [str(local)]
    _cmd_cache = cand
    return cand


def _run(args: list[str]) -> subprocess.CompletedProcess | None:
    c = yurumi_cmd()
    if not c:
        return None
    try:
        return subprocess.run([*c, *args], capture_output=True, text=True,
                              timeout=_TIMEOUT_S, check=False)
    except Exception:
        return None


def _target_profile(argv: list[str], profile_home: Path | None) -> str | None:
    """Perfil destino: ``-p <nome>`` no argv da entrega, ou basename do home."""
    if "-p" in argv:
        i = argv.index("-p")
        if i + 1 < len(argv) and argv[i + 1]:
            return argv[i + 1].strip().lower()
    if profile_home is not None:
        return profile_home.name.strip().lower() or None
    return None


def _canonico(nome: str) -> str:
    """Normaliza pelo roster canônico do Yurumi; fallback = nome cru."""
    r = _run(["gestao", "resolve", nome])
    if r is not None and r.returncode == 0 and r.stdout.strip():
        try:
            alvo = json.loads(r.stdout).get("destino")
            if alvo:
                return str(alvo)
        except Exception:
            pass
    return nome


def _sender(author: dict | None) -> str:
    """Remetente a partir do author da entrega (``bot:<perfil>`` -> ``<perfil>``)."""
    if not author:
        return "hermes"
    nome = str(author.get("name") or "").strip()
    if not nome:
        nome = str(author.get("id") or "").strip()
    nome = nome.removeprefix("bot:")
    return nome.lower() or "hermes"


def _delivery_id(dm_file: str) -> str:
    try:
        from bots.dm_delivery import _dm_delivery_id

        return _dm_delivery_id(dm_file)
    except Exception:
        return Path(dm_file).name


def _ja_registrada(delivery_id: str) -> bool:
    """Dedupe: já existe pendente com esse delivery_id no contexto?"""
    r = _run(["delegate", "list", "--json", "--status", "pendente"])
    if r is None or r.returncode != 0 or not r.stdout.strip():
        return False
    try:
        dados = json.loads(r.stdout)
        delegacoes = dados.get("delegacoes", dados) if isinstance(dados, dict) else dados
        for d in delegacoes or []:
            ctx = str(d.get("contexto") or "")
            if f"delivery_id={delivery_id}" in ctx:
                return True
    except Exception:
        return False
    return False


def registrar_delegacao(argv: list[str], dm_file: str,
                        profile_home: Path | None = None,
                        author: dict | None = None) -> dict | None:
    """Registra no Yurumi a delegação correspondente a esta entrega bot-mode.

    Retorna o resumo gravado, ou None se nada foi feito (fail-open). Nunca
    levanta exceção — a entrega é o caminho crítico.

    Kill-switch: ``HERMES_YURUMI_BRIDGE=0`` desliga a ponte sem mexer no código
    (usado pelos testes de "nenhum subprocesso" do runner local).
    """
    if os.environ.get("HERMES_YURUMI_BRIDGE", "1").strip().lower() in (
            "0", "false", "no", "off"):
        return None
    try:
        alvo = _target_profile(argv, profile_home)
        if not alvo:
            return None
        alvo = _canonico(alvo)
        de = _sender(author)
        did = _delivery_id(dm_file)
        if _ja_registrada(did):
            return {"ok": True, "duplicada": True, "delivery_id": did, "para": alvo}
        try:
            conteudo = Path(dm_file).read_text(encoding="utf-8-sig", errors="replace")
        except Exception:
            conteudo = ""
        conteudo = " ".join(conteudo.split())
        tarefa = conteudo[:_TAREFA_MAX] or "(entrega bot-mode sem texto)"
        resto = conteudo[_TAREFA_MAX:]
        ctx = (f"delivery_id={did} | origem=bot-mode | autor={de}"
               + (f" | {resto[:_CTX_MAX]}" if resto else ""))
        r = _run(["delegate", "add", alvo, tarefa, "--de", de,
                  "--contexto", ctx[:_CTX_MAX + 200]])
        if r is None or r.returncode != 0:
            return None
        return {"ok": True, "para": alvo, "de": de, "delivery_id": did,
                "stdout": (r.stdout or "").strip()[:200]}
    except Exception:
        return None
