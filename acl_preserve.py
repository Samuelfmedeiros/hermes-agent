"""Preserva ACL de usuários nomeados em chmod que zera bits de grupo (0700/0600).

Motivo (22-23/12/2026): `chmod 0700` sobre diretório com ACL estendida zera a
`mask` POSIX (`mask::r-x` -> `mask::---`), anulando `user:muse:r-x` e
quebrando roteamentos A2A que apontam para paths ~/.hermes.

Instalado via sitecustomize.py para cobrir TODOS os processos Python do Hermes,
não apenas dois pontos específicos de hermes_constants.py. Stdlib pura, sem
rede, sem custo, sem alterar group/other nem criar entradas novas.
"""

from __future__ import annotations

import contextlib
import os
import struct

_ACL_XATTR = "system.posix_acl_access"
_ACL_USER = 0x02
_ACL_MASK = 0x10


def _entries(raw: bytes):
    for off in range(4, len(raw) - 7, 8):
        yield struct.unpack_from("<HHI", raw, off)


def restore_mask(path, before: bytes) -> None:
    """Restaura a mask anterior (ou união dos ACL_USER se já foi zerada)."""
    if not before:
        return
    entries = list(_entries(before))
    nomeados = [perm for tag, perm, _ in entries if tag == _ACL_USER]
    if not nomeados:
        return
    mask = next((perm for tag, perm, _ in entries if tag == _ACL_MASK), None)
    if not mask:
        mask = 0
        for perm in nomeados:
            mask |= perm
    if not mask:
        return
    with contextlib.suppress(OSError, AttributeError, TypeError):
        atual = bytearray(os.getxattr(path, _ACL_XATTR))
        for off in range(4, len(atual) - 7, 8):
            if struct.unpack_from("<H", atual, off)[0] == _ACL_MASK:
                struct.pack_into("<H", atual, off + 2, mask)
                os.setxattr(path, _ACL_XATTR, bytes(atual))
                return


def install() -> None:
    orig = os.chmod

    def preserving_chmod(path, mode, *args, **kwargs):
        # Só modo sem bits de grupo zera a mask POSIX ACL.
        before = None
        if isinstance(mode, int) and (mode & 0o070) == 0:
            with contextlib.suppress(OSError, AttributeError, TypeError):
                before = os.getxattr(os.fspath(path), _ACL_XATTR)
        result = orig(path, mode, *args, **kwargs)
        if before:
            with contextlib.suppress(OSError, AttributeError, TypeError):
                restore_mask(os.fspath(path), before)
        return result

    if getattr(os.chmod, "__acl_preserving__", False):
        return
    preserving_chmod.__acl_preserving__ = True
    os.chmod = preserving_chmod
