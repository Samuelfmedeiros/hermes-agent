"""Hook de boot do Hermes: preserva ACL nomeada em chmod 0700 (ver acl_preserve.py)."""

import contextlib

with contextlib.suppress(Exception):
    import acl_preserve

    acl_preserve.install()
