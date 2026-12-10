from __future__ import annotations

import time
import unittest

from kaipanla_plate._challenge.native import android_jni_emulator as emu
from kaipanla_plate._challenge.native import kaipanla_guest_challenge as kgc


class AuthSignHarnessMemoryAndSpeedTests(unittest.TestCase):
    def test_zero_arena_leak_and_fast_aes_gcm_roundtrip(self) -> None:
        harness = emu.AuthSignHarness(kgc.SO_PATH, kgc.ASSET_PATH)
        harness.init_asset()
        self.assertGreater(harness._arena_mark, emu.HEAP_BASE)
        self.assertEqual(harness.elf_bytes, b"")

        sig = harness.sign("c" * 32, "f60aa0e1-b310-4793-9687-b78fbf94b5ff", "99", "1796683443")
        self.assertGreater(len(sig), 0)
        self.assertEqual(harness.alloc_cursor, harness._arena_mark)

        payload = b"kaipanla-realtime-frame-" * 120
        ct = harness.encode_aes_gcm(payload)
        self.assertGreater(len(ct), len(payload))
        self.assertEqual(harness.decode_aes_gcm(ct), payload)
        self.assertEqual(harness.alloc_cursor, harness._arena_mark)

        t0 = time.perf_counter()
        for _ in range(600):
            self.assertEqual(harness.decode_aes_gcm(ct), payload)
        elapsed = time.perf_counter() - t0

        self.assertEqual(harness.alloc_cursor, harness._arena_mark)
        self.assertEqual(harness.next_handle, harness._handle_mark)
        self.assertLess(elapsed, 6.0, f"expected range-bounded JIT decrypt to be fast, took {elapsed:.2f}s")


if __name__ == "__main__":
    unittest.main()
