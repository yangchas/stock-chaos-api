"""Public authentication and AES-GCM JNI emulator facade for Kaipanla socket streams."""

from __future__ import annotations

from pathlib import Path

from ._challenge.native.android_jni_emulator import AuthSignHarness
from ._challenge.native.kaipanla_guest_challenge import ASSET_PATH, SO_PATH

__all__ = [
    "ASSET_PATH",
    "AuthSignHarness",
    "SO_PATH",
    "create_auth_harness",
]


def create_auth_harness(
    *,
    so_path: Path | str = SO_PATH,
    asset_path: Path | str = ASSET_PATH,
    verbose: bool = False,
    init_asset: bool = True,
) -> AuthSignHarness:
    """Create a silent-by-default AuthSignHarness ready for long-lived streaming."""
    harness = AuthSignHarness(Path(so_path), Path(asset_path), verbose=verbose)
    if init_asset:
        harness.init_asset()
    return harness
