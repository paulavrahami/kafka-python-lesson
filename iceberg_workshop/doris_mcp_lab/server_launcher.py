"""Launch official Doris MCP 1.0.0 with a narrow release-label parser fix.

The official Doris 4.1.5 image reports a ``-release`` build label. MCP 1.0.0's
version parser accepts release candidates and commit hashes, but not that label.
This adapter extends only that parser's regular expression. The native parser
still records the exact raw version and the actual numeric version; all native
capability checks, permission checks, tools, SQL guards and transports remain.

No installed package file is edited. Importing this module applies no patch and
starts no server. It is suitable for launch by absolute path from an isolated
temporary working directory.
"""
from __future__ import annotations

import hashlib
import re
from importlib import metadata

SERVER_PACKAGE = "doris-mcp-server"
SERVER_VERSION = "1.0.0"
COMPATIBILITY_ID = "doris-mcp-1.0.0-release-label"

# Guard the exact reviewed parser, including its other matching boundaries.
# A package update or unexpected parser change must be reviewed explicitly.
_NATIVE_PATTERN_SHA256 = "8f4f61e6aff3b5f7fdac90f403ca828f6a62bb56c8fce8549014258cd219f142"
_NATIVE_SUFFIX = r"(?:-(?P<prerelease>rc\d+|alpha\d*|beta\d*))?"
_RELEASE_SUFFIX = r"(?:-release|-(?P<prerelease>rc\d+|alpha\d*|beta\d*))?"


def apply_release_label_compatibility():
    """Extend the pinned native regex, preserving raw observed version evidence.

    Only ``-release`` is added as a stable-build suffix. The existing optional
    hex commit remains supported. Arbitrary suffixes are not stripped and no
    server version, capability result or privilege is supplied or overridden.
    Returns whether this process's regex changed; repeated calls are harmless.
    """
    if metadata.version(SERVER_PACKAGE) != SERVER_VERSION:
        raise RuntimeError("The Doris release-label adapter requires doris-mcp-server==1.0.0.")

    from doris_mcp_server.tools import doris_version

    pattern = doris_version._VERSION_PATTERN
    text = pattern.pattern
    already_applied = text.count(_RELEASE_SUFFIX) == 1
    native_text = text.replace(_RELEASE_SUFFIX, _NATIVE_SUFFIX) if already_applied else text
    if (hashlib.sha256(native_text.encode("utf-8")).hexdigest() != _NATIVE_PATTERN_SHA256
            or pattern.flags != int(re.IGNORECASE | re.VERBOSE | re.UNICODE)
            or native_text.count(_NATIVE_SUFFIX) != 1):
        raise RuntimeError("The installed Doris version parser differs from the reviewed 1.0.0 parser.")
    if already_applied:
        return False

    doris_version._VERSION_PATTERN = re.compile(
        native_text.replace(_NATIVE_SUFFIX, _RELEASE_SUFFIX), pattern.flags)
    return True


def main():
    apply_release_label_compatibility()
    from doris_mcp_server.main import main_sync
    main_sync()


if __name__ == "__main__":
    main()
