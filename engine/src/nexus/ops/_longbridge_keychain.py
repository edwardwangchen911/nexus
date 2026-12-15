"""One macOS keychain record for Longbridge paper quotes. No credential subprocess."""

from __future__ import annotations

import ctypes as ct
import sys
from typing import Protocol

_SERVICE = b"nexus.longbridge.paper-quotes.v1"
_ACCOUNT = b"local-three-us"
_NOT_FOUND = -25300


class Store(Protocol):
    def load(self) -> bytes | None: ...
    def put(self, value: bytes, *, create: bool) -> None: ...


class Keychain:
    sec: ct.CDLL
    cf: ct.CDLL
    identity: tuple[None, int, bytes, int, bytes]

    def __init__(self) -> None:
        if sys.platform != "darwin":
            raise OSError("macos_required")
        self.sec = ct.CDLL("/System/Library/Frameworks/Security.framework/Security")
        self.cf = ct.CDLL("/System/Library/Frameworks/CoreFoundation.framework/CoreFoundation")
        ptr, size, buf = ct.c_void_p, ct.c_uint32, ct.c_char_p
        common = (ptr, size, buf, size, buf)
        self.sec.SecKeychainAddGenericPassword.argtypes = [*common, size, buf, ptr]
        self.sec.SecKeychainFindGenericPassword.argtypes = [*common, ptr, ptr, ptr]
        self.sec.SecKeychainItemModifyAttributesAndData.argtypes = [ptr, ptr, size, buf]
        self.sec.SecKeychainItemFreeContent.argtypes = [ptr, ptr]
        self.cf.CFRelease.argtypes = [ptr]
        self.cf.CFRelease.restype = None
        self.identity = (None, len(_SERVICE), _SERVICE, len(_ACCOUNT), _ACCOUNT)

    @staticmethod
    def _success(status: int) -> None:
        if status != 0:
            raise OSError("keychain_unavailable")

    def load(self) -> bytes | None:
        length, data = ct.c_uint32(), ct.c_void_p()
        status = self.sec.SecKeychainFindGenericPassword(
            *self.identity, ct.byref(length), ct.byref(data), None
        )
        if status == _NOT_FOUND:
            return None
        self._success(status)
        try:
            if not data or not 0 < length.value <= 65536:
                raise OSError("invalid_record")
            return ct.string_at(data, length.value)
        finally:
            self.sec.SecKeychainItemFreeContent(None, data)

    def put(self, value: bytes, *, create: bool) -> None:
        if not 0 < len(value) <= 65536:
            raise OSError("invalid_record")
        if create:
            self._success(
                self.sec.SecKeychainAddGenericPassword(*self.identity, len(value), value, None)
            )
        else:
            item = ct.c_void_p()
            self._success(
                self.sec.SecKeychainFindGenericPassword(*self.identity, None, None, ct.byref(item))
            )
            try:
                self._success(
                    self.sec.SecKeychainItemModifyAttributesAndData(item, None, len(value), value)
                )
            finally:
                self.cf.CFRelease(item)
        if self.load() != value:
            raise OSError("keychain_readback")
