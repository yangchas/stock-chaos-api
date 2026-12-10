"""Minimal AArch64/JNI harness for the Kaipanla APK's authSign library."""
from __future__ import annotations

import json
import hashlib
import os
import struct
import time
from pathlib import Path

from elftools.elf.elffile import ELFFile
from unicorn import Uc, UC_ARCH_ARM64, UC_MODE_ARM, UC_HOOK_CODE, UC_PROT_ALL
from unicorn.arm64_const import (
    UC_ARM64_REG_PC, UC_ARM64_REG_SP, UC_ARM64_REG_LR,
    UC_ARM64_REG_TPIDR_EL0, UC_ARM64_REG_X0, UC_ARM64_REG_X1,
    UC_ARM64_REG_X2, UC_ARM64_REG_X3, UC_ARM64_REG_X4,
    UC_ARM64_REG_X5, UC_ARM64_REG_X6, UC_ARM64_REG_X7,
)


PAGE = 0x1000
BASE = 0x100000
STUB_BASE = 0x40000000
STUB_SIZE = 0x100000
ENV_BASE = 0x41000000
STACK_BASE = 0x42000000
STACK_SIZE = 0x400000
HEAP_BASE = 0x50000000
HEAP_SIZE = 0x4000000
TLS_BASE = 0x57000000
SENTINEL = STUB_BASE + STUB_SIZE - 0x100
CALLBACK_RETURN = STUB_BASE + STUB_SIZE - 0x80
RET_INSN = struct.pack("<I", 0xD65F03C0)


def align(value: int, amount: int = PAGE) -> int:
    return (value + amount - 1) & ~(amount - 1)


class AuthSignHarness:
    def __init__(self, so_path: Path, asset_path: Path, verbose: bool = True):
        self.so_path = Path(so_path)
        self.asset_path = Path(asset_path)
        self.asset = self.asset_path.read_bytes()
        self.verbose = verbose
        self.uc = Uc(UC_ARCH_ARM64, UC_MODE_ARM)
        self.alloc_cursor = HEAP_BASE
        self.alloc_sizes: dict[int, int] = {}
        self.stub_cursor = STUB_BASE
        self.stub_handlers: dict[int, str] = {}
        self.stub_by_name: dict[str, int] = {}
        self.unknown_logged: set[str] = set()
        self.class_names: dict[int, str] = {}
        self.jstring_values: dict[int, str] = {}
        self.field_names: dict[int, tuple[str, str]] = {}
        self.method_names: dict[int, tuple[str, str, str]] = {}
        self.objects: dict[int, dict[str, object]] = {}
        self.class_handles_by_name: dict[str, int] = {}
        self.instance_classes: dict[int, int] = {}
        self.signature_cert = (self.so_path.parent / "apk_signer_cert.der").read_bytes()
        self.next_handle = ENV_BASE + 0x10000
        self.byte_arrays: dict[int, dict[str, object]] = {}
        self.asset_offsets: dict[int, int] = {}
        self.asset_manager_handle = ENV_BASE + 0x8000
        self.asset_handle = ENV_BASE + 0x8010
        self.once_done: set[int] = set()
        self.callback_stack: list[int] = []
        self.tls_errno = TLS_BASE + 0x100
        self.symbol_values: dict[str, int] = {}
        self.undefined_symbols: set[str] = set()
        self._load_elf()
        self._map_runtime()
        self._map_jni()
        self._relocate()
        # Only intercept stub / JNI / sentinel addresses instead of every ARM64
        # instruction (~228x faster AES-GCM decryption).
        self.uc.hook_add(
            UC_HOOK_CODE,
            self._code_hook,
            begin=STUB_BASE,
            end=STUB_BASE + STUB_SIZE - 1,
        )
        self._arena_mark = 0
        self._handle_mark = 0
        self._tb_calls = 0
        self._has_flush_tb = hasattr(self.uc, "ctl_flush_tb")
        self._warmed_up = False
        # Release the 3.95 MB raw ELF copy once PT_LOAD and relocations are mapped.
        self.elf_bytes = b""
        self.elf = None  # type: ignore[assignment]
        try:
            self._stream.close()
        except Exception:
            pass

    def say(self, *parts: object) -> None:
        if self.verbose:
            print(*parts)

    def _load_elf(self) -> None:
        self._stream = self.so_path.open("rb")
        self.elf = ELFFile(self._stream)
        self.elf_bytes = self.so_path.read_bytes()
        loads = [s for s in self.elf.iter_segments() if s["p_type"] == "PT_LOAD"]
        lo = min(int(s["p_vaddr"]) for s in loads)
        hi = max(int(s["p_vaddr"] + s["p_memsz"]) for s in loads)
        self.image_start = BASE + (lo & ~(PAGE - 1))
        self.image_end = BASE + align(hi)
        self.uc.mem_map(self.image_start, self.image_end - self.image_start, UC_PROT_ALL)
        for seg in loads:
            start = BASE + int(seg["p_vaddr"])
            size = int(seg["p_filesz"])
            if size:
                off = int(seg["p_offset"])
                self.uc.mem_write(start, self.elf_bytes[off:off + size])
        dynsym = self.elf.get_section_by_name(".dynsym")
        for sym in dynsym.iter_symbols():
            if sym.name:
                if sym["st_shndx"] == "SHN_UNDEF":
                    self.undefined_symbols.add(sym.name)
                else:
                    self.symbol_values[sym.name] = BASE + int(sym["st_value"])
        self.export_addresses = {
            sym.name: BASE + int(sym["st_value"])
            for sym in dynsym.iter_symbols()
            if sym.name.startswith("Java_") and sym["st_shndx"] != "SHN_UNDEF"
        }
        self.say("ELF mapped", hex(self.image_start), hex(self.image_end),
                 "undefined", len(self.undefined_symbols))

    def _map_runtime(self) -> None:
        for addr, size in [
            (STUB_BASE, STUB_SIZE),
            (ENV_BASE, 0x20000),
            (STACK_BASE, STACK_SIZE),
            (HEAP_BASE, HEAP_SIZE),
            (TLS_BASE, PAGE),
        ]:
            self.uc.mem_map(addr, size, UC_PROT_ALL)
        self.uc.mem_write(SENTINEL, RET_INSN)
        self.uc.mem_write(CALLBACK_RETURN, RET_INSN)
        self.uc.mem_write(TLS_BASE + 0x28, struct.pack("<Q", 0xA17C0FFEE1234567))
        for name in sorted(self.undefined_symbols):
            self._new_stub(name)
        self.sentinel_addr = SENTINEL

    def _new_stub(self, name: str) -> int:
        old = self.stub_by_name.get(name)
        if old is not None:
            return old
        addr = self.stub_cursor
        self.stub_cursor += 0x10
        if addr >= STUB_BASE + STUB_SIZE - 0x200:
            raise RuntimeError("stub region exhausted")
        self.uc.mem_write(addr, RET_INSN)
        self.stub_handlers[addr] = name
        self.stub_by_name[name] = addr
        return addr

    def _map_jni(self) -> None:
        self.env_addr = ENV_BASE
        self.table_addr = ENV_BASE + 0x1000
        self.uc.mem_write(self.env_addr, struct.pack("<Q", self.table_addr))
        generic = self._new_stub("JNI_unknown")
        table = bytearray(234 * 8)
        for idx in range(234):
            struct.pack_into("<Q", table, idx * 8, generic)
        methods = {
            6: "JNI_FindClass",
            17: "JNI_DeleteLocalRef",
            31: "JNI_GetObjectClass",
            33: "JNI_GetMethodID",
            35: "JNI_CallObjectMethodV",
            94: "JNI_GetFieldID",
            95: "JNI_GetObjectField",
            113: "JNI_GetStaticMethodID",
            144: "JNI_GetStaticFieldID",
            145: "JNI_GetStaticObjectField",
            115: "JNI_CallStaticObjectMethodV",
            167: "JNI_NewStringUTF",
            168: "JNI_GetStringUTFLength",
            169: "JNI_GetStringUTFChars",
            170: "JNI_ReleaseStringUTFChars",
            171: "JNI_GetArrayLength",
            173: "JNI_GetObjectArrayElement",
            176: "JNI_NewByteArray",
            184: "JNI_GetByteArrayElements",
            192: "JNI_ReleaseByteArrayElements",
            208: "JNI_SetByteArrayRegion",
            228: "JNI_ExceptionCheck",
        }
        for idx, name in methods.items():
            addr = self._new_stub(name)
            struct.pack_into("<Q", table, idx * 8, addr)
        self.uc.mem_write(self.table_addr, bytes(table))

    def _relocate(self) -> None:
        for section in self.elf.iter_sections():
            if not section.name.startswith(".rela"):
                continue
            symtab = self.elf.get_section(section["sh_link"])
            for rel in section.iter_relocations():
                typ = int(rel["r_info_type"])
                dest = BASE + int(rel["r_offset"])
                addend = int(rel["r_addend"])
                if typ == 1027:  # R_AARCH64_RELATIVE
                    value = BASE + addend
                else:
                    sym = symtab.get_symbol(int(rel["r_info_sym"]))
                    if sym["st_shndx"] == "SHN_UNDEF":
                        # libauthSign exports its own OpenSSL/SM4 symbols, while
                        # its PLT relocations still name the dynamic undefined
                        # entries. Resolve those to the in-image implementation.
                        value = self.symbol_values.get(sym.name, self._new_stub(sym.name))
                    else:
                        value = BASE + int(sym["st_value"])
                    value = (value + addend) & 0xFFFFFFFFFFFFFFFF
                self.uc.mem_write(dest, struct.pack("<Q", value))

    def _alloc(self, size: int) -> int:
        size = max(1, int(size))
        addr = align(self.alloc_cursor, 16)
        self.alloc_cursor = addr + align(size, 16)
        if self.alloc_cursor >= HEAP_BASE + HEAP_SIZE:
            raise MemoryError("emulated heap exhausted")
        self.alloc_sizes[addr] = size
        return addr

    def _read(self, addr: int, size: int) -> bytes:
        if not addr or size <= 0:
            return b""
        return bytes(self.uc.mem_read(addr, size))

    def _write(self, addr: int, data: bytes) -> None:
        if addr and data:
            self.uc.mem_write(addr, data)

    def _read_cstr(self, addr: int, limit: int = 8192) -> bytes:
        if not addr:
            return b""
        out = bytearray()
        for off in range(limit):
            b = self.uc.mem_read(addr + off, 1)[0]
            if b == 0:
                break
            out.append(b)
        return bytes(out)

    def _write_cstr(self, value: str | bytes) -> int:
        data = value.encode("utf-8") if isinstance(value, str) else value
        addr = self._alloc(len(data) + 1)
        self._write(addr, data + b"\0")
        return addr

    def _reg(self, reg: int) -> int:
        return int(self.uc.reg_read(reg))

    def _set_x0(self, value: int) -> None:
        self.uc.reg_write(UC_ARM64_REG_X0, value & 0xFFFFFFFFFFFFFFFF)

    def _jni_handle(self) -> int:
        self.next_handle += 0x10
        return self.next_handle

    def _class_handle(self, name: str) -> int:
        handle = self.class_handles_by_name.get(name)
        if handle is None:
            handle = self._jni_handle()
            self.class_handles_by_name[name] = handle
            self.class_names[handle] = name
        return handle

    def _object_handle(self, kind: str, **values: object) -> int:
        handle = self._jni_handle()
        class_names = {
            "application": "android/app/Application",
            "package_manager": "android/content/pm/PackageManager",
            "package_info": "android/content/pm/PackageInfo",
            "signature": "android/content/pm/Signature",
            "signature_array": "[Landroid/content/pm/Signature;",
        }
        self.objects[handle] = {"kind": kind, **values}
        self.instance_classes[handle] = self._class_handle(class_names[kind])
        return handle

    def _va_arg(self, va_list: int) -> int:
        """Read the next general-purpose argument from an AArch64 va_list."""
        if not va_list:
            return 0
        gr_top = struct.unpack("<Q", self._read(va_list + 8, 8))[0]
        gr_offs = struct.unpack("<i", self._read(va_list + 24, 4))[0]
        if gr_offs < 0:
            addr = gr_top + gr_offs
            value = struct.unpack("<Q", self._read(addr, 8))[0]
            self._write(va_list + 24, struct.pack("<i", gr_offs + 8))
            return value
        stack = struct.unpack("<Q", self._read(va_list, 8))[0]
        value = struct.unpack("<Q", self._read(stack, 8))[0]
        self._write(va_list, struct.pack("<Q", stack + 8))
        return value

    def _jni_handler(self, name: str) -> None:
        x0, x1, x2, x3, x4 = (self._reg(r) for r in (
            UC_ARM64_REG_X0, UC_ARM64_REG_X1, UC_ARM64_REG_X2,
            UC_ARM64_REG_X3, UC_ARM64_REG_X4,
        ))
        if name == "JNI_FindClass":
            text = self._read_cstr(x1).decode("utf-8", "replace")
            handle = self._class_handle(text)
            self._set_x0(handle)
        elif name == "JNI_GetObjectClass":
            obj = self.objects.get(x1)
            handle = self.instance_classes.get(x1)
            if obj and handle is None:
                kind = str(obj.get("kind", ""))
                class_names = {
                    "application": "android/app/Application",
                    "package_manager": "android/content/pm/PackageManager",
                    "package_info": "android/content/pm/PackageInfo",
                    "signature": "android/content/pm/Signature",
                    "signature_array": "[Landroid/content/pm/Signature;",
                }
                handle = self._class_handle(class_names[kind])
                self.instance_classes[x1] = handle
            self._set_x0(handle or 0)
        elif name in ("JNI_GetMethodID", "JNI_GetStaticMethodID"):
            cls = self.class_names.get(x1, "")
            method = self._read_cstr(x2).decode("utf-8", "replace")
            sig = self._read_cstr(x3).decode("utf-8", "replace")
            handle = self._jni_handle()
            self.method_names[handle] = (cls, method, sig)
            self.say("JNI GetMethodID", cls, method, sig, hex(handle))
            self._set_x0(handle)
        elif name == "JNI_GetFieldID":
            cls = self.class_names.get(x1, "")
            field = self._read_cstr(x2).decode("utf-8", "replace")
            sig = self._read_cstr(x3).decode("utf-8", "replace")
            handle = self._jni_handle()
            self.field_names[handle] = (cls, field)
            self.say("JNI GetFieldID", cls, field, sig, hex(handle))
            self._set_x0(handle)
        elif name == "JNI_CallStaticObjectMethodV":
            method = self.method_names.get(x2, ("", "", ""))
            self.say("JNI CallStaticObjectMethodV", method)
            if method[1] == "currentApplication":
                self._set_x0(self._object_handle("application"))
            else:
                self._set_x0(0)
        elif name == "JNI_CallObjectMethodV":
            obj = self.objects.get(x1, {})
            method = self.method_names.get(x2, ("", "", ""))
            kind = str(obj.get("kind", ""))
            self.say("JNI CallObjectMethodV", kind, method)
            if method[1] == "getPackageName":
                handle = self._jni_handle()
                self.jstring_values[handle] = "com.aiyu.kaipanla"
                self._set_x0(handle)
            elif method[1] == "getPackageManager":
                self._set_x0(self._object_handle("package_manager"))
            elif method[1] == "getPackageInfo":
                package_name = self._va_arg(x3)
                flags = self._va_arg(x3)
                self.say("JNI getPackageInfo args", self.jstring_values.get(package_name), flags)
                self._set_x0(self._object_handle("package_info"))
            elif method[1] == "toByteArray":
                h = self._jni_handle()
                self.byte_arrays[h] = {"length": len(self.signature_cert), "data": bytearray(self.signature_cert)}
                self._set_x0(h)
            else:
                self._set_x0(0)
        elif name == "JNI_GetObjectField":
            obj = self.objects.get(x1, {})
            field = self.field_names.get(x2, ("", ""))[1]
            if obj.get("kind") == "package_info" and field == "signatures":
                sig = self._object_handle("signature")
                array = self._object_handle("signature_array", items=[sig])
                self._set_x0(array)
            else:
                self._set_x0(0)
        elif name == "JNI_GetStaticFieldID":
            cls = self.class_names.get(x1, "")
            field = self._read_cstr(x2).decode("utf-8", "replace")
            handle = self._jni_handle()
            self.field_names[handle] = (cls, field)
            self._set_x0(handle)
        elif name == "JNI_GetStaticObjectField":
            cls, field = self.field_names.get(x2, ("", ""))
            values = {
                ("com/yzj/kaipanh/common/Config", "channelID"): "4",
                ("com/yzj/kaipanh/common/Config", "versionName"): "6.4.20.1",
                ("com/yzj/kaipanh/volley/ApiConfig", "apiVersion"): "w49",
            }
            text = values.get((cls, field), "")
            handle = self._jni_handle()
            self.jstring_values[handle] = text
            self._set_x0(handle)
        elif name == "JNI_GetArrayLength":
            arr = self.byte_arrays.get(x1)
            if arr is not None:
                self._set_x0(int(arr["length"]))
            else:
                self._set_x0(len(self.objects.get(x1, {}).get("items", [])))
        elif name == "JNI_GetObjectArrayElement":
            items = self.objects.get(x1, {}).get("items", [])
            self._set_x0(int(items[x2]) if 0 <= x2 < len(items) else 0)
        elif name == "JNI_GetStringUTFChars":
            value = self.jstring_values.get(x1)
            self.say("JNI GetStringUTFChars", hex(x1), repr(value))
            if value is None:
                self._set_x0(0)
            else:
                self._set_x0(self._write_cstr(value))
        elif name == "JNI_GetStringUTFLength":
            value = self.jstring_values.get(x1, "")
            self._set_x0(len(value.encode("utf-8")))
        elif name == "JNI_NewStringUTF":
            value = self._read_cstr(x1).decode("utf-8", "replace")
            handle = self._jni_handle()
            self.jstring_values[handle] = value
            self._set_x0(handle)
        elif name == "JNI_NewByteArray":
            length = max(0, min(x1, 16 * 1024 * 1024))
            handle = self._jni_handle()
            self.byte_arrays[handle] = {"length": length, "data": bytearray(length)}
            self.say("JNI NewByteArray", length, hex(handle))
            self._set_x0(handle)
        elif name == "JNI_GetByteArrayElements":
            entry = self.byte_arrays.get(x1)
            if entry is None:
                self._set_x0(0)
            else:
                data = bytes(entry["data"])
                ptr = self._alloc(len(data))
                self._write(ptr, data)
                self._set_x0(ptr)
        elif name == "JNI_ReleaseByteArrayElements":
            self._set_x0(0)
        elif name == "JNI_SetByteArrayRegion":
            entry = self.byte_arrays.get(x1)
            start, length = x2, min(x3, 16 * 1024 * 1024)
            self.say("JNI SetByteArrayRegion", hex(x1), start, length, hex(x4))
            if entry is not None and start + length <= int(entry["length"]):
                entry["data"][start:start + length] = self._read(x4, length)
            self._set_x0(0)
        elif name in ("JNI_DeleteLocalRef", "JNI_ReleaseStringUTFChars"):
            self._set_x0(0)
        elif name == "JNI_ExceptionCheck":
            self._set_x0(0)
        else:
            self._set_x0(0)

    def _external_handler(self, name: str) -> None:
        uc = self.uc
        x = [self._reg(r) for r in (
            UC_ARM64_REG_X0, UC_ARM64_REG_X1, UC_ARM64_REG_X2, UC_ARM64_REG_X3,
            UC_ARM64_REG_X4, UC_ARM64_REG_X5, UC_ARM64_REG_X6, UC_ARM64_REG_X7,
        )]
        ret = 0
        if name.startswith(("AAsset", "EVP_", "SHA256", "clock_gettime")):
            self.say("native import", name, [hex(v) for v in x[:5]])
        try:
            if name == "AAssetManager_fromJava":
                ret = self.asset_manager_handle
            elif name == "AAssetManager_open":
                asset_name = self._read_cstr(x[1]).decode("utf-8", "replace")
                if asset_name == "middle_new.bin":
                    self.asset_offsets[self.asset_handle] = 0
                    ret = self.asset_handle
            elif name == "AAsset_getLength":
                ret = len(self.asset)
            elif name == "AAsset_read":
                off = self.asset_offsets.get(x[0], 0)
                n = min(x[2], len(self.asset) - off)
                self._write(x[1], self.asset[off:off + n])
                self.asset_offsets[x[0]] = off + n
                ret = n
            elif name == "SHA256":
                digest = hashlib.sha256(self._read(x[0], x[1])).digest()
                self._write(x[2], digest)
                ret = x[2]
            elif name in ("AAsset_close", "free", "__cxa_atexit", "pthread_mutex_lock", "pthread_mutex_unlock",
                          "pthread_rwlock_rdlock", "pthread_rwlock_wrlock", "pthread_rwlock_unlock",
                          "pthread_setspecific", "pthread_key_delete", "mprotect", "munmap", "mlock",
                          "madvise", "close", "fclose", "fflush", "sigfillset", "sigdelset",
                          "sigprocmask", "sigaction", "shutdown", "openlog", "closelog", "syslog",
                          "android_set_abort_message"):
                ret = 0
            elif name in ("malloc", "_Znwm", "calloc", "realloc", "posix_memalign"):
                if name == "calloc":
                    size = x[0] * x[1]
                    ret = self._alloc(size)
                    self._write(ret, b"\0" * min(size, 1024 * 1024))
                elif name == "realloc":
                    old, size = x[0], x[1]
                    ret = self._alloc(size)
                    old_size = self.alloc_sizes.get(old, 0)
                    if old and old_size:
                        self._write(ret, self._read(old, min(old_size, size)))
                elif name == "posix_memalign":
                    ptr = self._alloc(x[2])
                    self._write(x[0], struct.pack("<Q", ptr))
                    ret = 0
                else:
                    ret = self._alloc(x[0])
            elif name in ("memcpy", "__memcpy_chk", "memmove", "__memmove_chk"):
                n = x[2]
                self._write(x[0], self._read(x[1], n))
                ret = x[0]
            elif name == "memset":
                n = min(x[2], 64 * 1024 * 1024)
                self._write(x[0], bytes([x[1] & 255]) * n)
                ret = x[0]
            elif name == "memcmp":
                a, b = self._read(x[0], x[2]), self._read(x[1], x[2])
                ret = 0 if a == b else (-1 if a < b else 1)
            elif name in ("strlen", "__strlen_chk"):
                ret = len(self._read_cstr(x[0]))
            elif name in ("strcpy", "strncpy", "strcat"):
                src = self._read_cstr(x[1])
                if name == "strncpy":
                    src = src[:x[2]].ljust(x[2], b"\0")
                elif name == "strcat":
                    dst = self._read_cstr(x[0])
                    src = dst + src
                self._write(x[0], src + b"\0")
                ret = x[0]
            elif name in ("strcmp", "strncmp"):
                a, b = self._read_cstr(x[0]), self._read_cstr(x[1])
                if name == "strncmp":
                    a, b = a[:x[2]], b[:x[2]]
                ret = 0 if a == b else (-1 if a < b else 1)
            elif name == "strstr":
                a, b = self._read_cstr(x[0]), self._read_cstr(x[1])
                pos = a.find(b)
                ret = 0 if pos < 0 else x[0] + pos
            elif name in ("strchr", "strrchr", "memchr"):
                a = self._read(x[0], x[2]) if name == "memchr" else self._read_cstr(x[0])
                char = bytes([x[1] & 255])
                pos = a.rfind(char) if name == "strrchr" else a.find(char)
                ret = 0 if pos < 0 else x[0] + pos
            elif name == "clock_gettime":
                now = time.time()
                self._write(x[1], struct.pack("<qq", int(now), int((now % 1) * 1_000_000_000)))
                ret = 0
            elif name == "gettimeofday":
                now = time.time()
                self._write(x[0], struct.pack("<qq", int(now), int((now % 1) * 1_000_000)))
                ret = 0
            elif name == "time":
                ret = int(time.time())
                if x[0]:
                    self._write(x[0], struct.pack("<q", ret))
            elif name in ("getuid", "geteuid"):
                ret = 10000
            elif name in ("getpid", "gettid"):
                ret = 731
            elif name == "getauxval":
                ret = 0
            elif name == "sysconf":
                ret = 4096 if x[0] in (30, 30 & 0xFFFFFFFFFFFFFFFF) else 1
            elif name in ("getenv", "__errno", "pthread_getspecific", "dlerror", "fopen", "opendir"):
                if name == "__errno":
                    ret = self.tls_errno
                else:
                    ret = 0
            elif name == "__system_property_get":
                self._write(x[1], b"\0")
                ret = 0
            elif name == "pthread_key_create":
                self._write(x[0], struct.pack("<I", 1))
                ret = 0
            elif name == "pthread_once":
                once, callback = x[0], x[1]
                val = struct.unpack("<I", self._read(once, 4))[0] if once else 1
                if once and not val:
                    self._write(once, struct.pack("<I", 1))
                    self.callback_stack.append(self._reg(UC_ARM64_REG_LR))
                    uc.reg_write(UC_ARM64_REG_LR, CALLBACK_RETURN)
                    uc.reg_write(UC_ARM64_REG_PC, callback)
                    return
                ret = 0
            elif name in ("fgets", "fread", "read", "getentropy"):
                if name == "getentropy":
                    self._write(x[0], os.urandom(min(x[1], 4096)))
                    ret = 0
                else:
                    ret = 0 if name != "read" else -1
            elif name in ("write", "fwrite", "fputc", "putchar", "printf", "fprintf", "vfprintf", "sprintf", "snprintf", "__vsnprintf_chk", "vasprintf"):
                if name in ("snprintf", "sprintf", "__vsnprintf_chk"):
                    self._write(x[0], b"\0")
                ret = 0
            elif name in ("stat", "fstat", "__open_2", "socket", "connect", "bind", "listen", "accept",
                          "getsockopt", "setsockopt", "getsockname", "gethostbyname", "getaddrinfo",
                          "getnameinfo", "freeaddrinfo", "select", "ioctl", "syscall", "dlopen", "dlclose",
                          "dl_iterate_phdr", "abort", "__stack_chk_fail"):
                ret = -1 if name not in ("dlclose", "abort", "__stack_chk_fail") else 0
                if name in ("abort", "__stack_chk_fail"):
                    raise RuntimeError("native abort via " + name)
            else:
                if name not in self.unknown_logged:
                    self.unknown_logged.add(name)
                    self.say("unhandled import:", name, "args", [hex(v) for v in x[:4]])
        except Exception as exc:
            self.say("stub error:", name, repr(exc), "args", [hex(v) for v in x[:4]])
            raise
        self._set_x0(ret)

    def _code_hook(self, uc: Uc, address: int, size: int, _user: object) -> None:
        if address == SENTINEL:
            uc.emu_stop()
            return
        if address == CALLBACK_RETURN:
            if self.callback_stack:
                retaddr = self.callback_stack.pop()
                uc.reg_write(UC_ARM64_REG_X0, 0)
                uc.reg_write(UC_ARM64_REG_LR, retaddr)
                uc.reg_write(UC_ARM64_REG_PC, retaddr)
            else:
                uc.emu_stop()
            return
        name = self.stub_handlers.get(address)
        if not name:
            return
        if name.startswith("JNI_"):
            self._jni_handler(name)
        elif name == "JNI_unknown":
            self._set_x0(0)
        else:
            self._external_handler(name)

    def call(self, address: int, args: list[int], name: str = "native") -> int:
        regs = [UC_ARM64_REG_X0, UC_ARM64_REG_X1, UC_ARM64_REG_X2, UC_ARM64_REG_X3,
                UC_ARM64_REG_X4, UC_ARM64_REG_X5, UC_ARM64_REG_X6, UC_ARM64_REG_X7]
        for idx, reg in enumerate(regs):
            self.uc.reg_write(reg, args[idx] if idx < len(args) else 0)
        self.uc.reg_write(UC_ARM64_REG_SP, STACK_BASE + STACK_SIZE - 0x100)
        self.uc.reg_write(UC_ARM64_REG_TPIDR_EL0, TLS_BASE)
        self.uc.reg_write(UC_ARM64_REG_LR, SENTINEL)
        self.uc.reg_write(UC_ARM64_REG_PC, address)
        self.say("call", name, hex(address), "args", [hex(a) for a in args])
        self.uc.emu_start(address, SENTINEL, timeout=30_000_000, count=0)
        result = self._reg(UC_ARM64_REG_X0)
        self.say("return", name, hex(result), "pc", hex(self._reg(UC_ARM64_REG_PC)))
        return result

    def _reset_ephemeral(self) -> None:
        if self._arena_mark:
            self.alloc_cursor = self._arena_mark
            self.next_handle = self._handle_mark
            self.byte_arrays.clear()
            self.jstring_values.clear()
        if self._has_flush_tb:
            self._tb_calls += 1
            if self._tb_calls >= 500:
                self._tb_calls = 0
                self.uc.ctl_flush_tb()

    def init_asset(self) -> None:
        method = "Java_com_yzj_kaipanh_newindex_data_SocketRepository_initBaxPwd"
        self.call(self.export_addresses[method], [self.env_addr, ENV_BASE + 0x2000,
                  self.asset_manager_handle], "initBaxPwd")
        if not self._warmed_up:
            self._warmed_up = True
            # Trigger one-time pthread_once / OpenSSL lazy heap allocations
            # before capturing the reusable ephemeral arena mark.
            _ = self.sign("w" * 32, "f60aa0e1-b310-4793-9687-b78fbf94b5ff", "99", "1796683443")
            wrapped = self._byte_array_native("encodeAESGCMMsg", b"warmup")
            _ = self._byte_array_native("decodeAESGCMMsg", wrapped)
            self.byte_arrays.clear()
            self.jstring_values.clear()
            self.alloc_sizes.clear()
            self._arena_mark = self.alloc_cursor
            self._handle_mark = self.next_handle

    def sign(self, challenge: str, device_id: str, conn_type: str, server_time: str) -> bytes:
        try:
            handles: list[int] = []
            for value in (challenge, device_id, conn_type, server_time):
                h = self._jni_handle()
                self.jstring_values[h] = value
                handles.append(h)
            method = "Java_com_yzj_kaipanh_newindex_data_SocketRepository_whiteBoxEncrypt"
            ret = self.call(self.export_addresses[method],
                            [self.env_addr, ENV_BASE + 0x2000, *handles], "whiteBoxEncrypt")
            arr = self.byte_arrays.get(ret)
            if arr is None:
                return b""
            return bytes(arr["data"])
        finally:
            self._reset_ephemeral()

    def encode_aes_gcm(self, data: bytes) -> bytes:
        return self._byte_array_native("encodeAESGCMMsg", data)

    def decode_aes_gcm(self, data: bytes) -> bytes:
        return self._byte_array_native("decodeAESGCMMsg", data)

    def _byte_array_native(self, method_name: str, data: bytes) -> bytes:
        try:
            handle = self._jni_handle()
            self.byte_arrays[handle] = {"length": len(data), "data": bytearray(data)}
            method = f"Java_com_yzj_kaipanh_newindex_data_SocketRepository_{method_name}"
            ret = self.call(self.export_addresses[method],
                            [self.env_addr, ENV_BASE + 0x2000, handle], method_name)
            arr = self.byte_arrays.get(ret)
            if arr is None:
                return b""
            return bytes(arr["data"])
        finally:
            self._reset_ephemeral()


if __name__ == "__main__":
    root = Path(__file__).resolve().parents[2]
    harness = AuthSignHarness(
        root / "analysis/native/libauthSign.so",
        root / "analysis/assets/middle_new.bin",
    )
    harness.init_asset()
    gptr = struct.unpack("<Q", harness._read(BASE + 0x3C86A0, 8))[0]
    print("whitebox global", hex(gptr), "asset bytes read", sum(harness.asset_offsets.values()))
    signature = harness.sign("challenge", "00000000-0000-4000-8000-000000000001", "99", "1700000000")
    print("byte arrays", {hex(k): v["length"] for k, v in harness.byte_arrays.items()})
    print("signature bytes", len(signature), "hex", signature.hex())
