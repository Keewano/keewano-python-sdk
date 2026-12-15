"""Best-effort host/environment introspection for the launch event burst.

A native Python application has no mobile-style platform services, so - unlike the Android
SDK's ``KAutoTracker`` - this gathers what the standard library can portably report and
degrades gracefully (returning empty/zero) when a value is unavailable. Nothing here raises.
"""

from __future__ import annotations

import locale
import os
import platform
import shlex
import sys
from typing import Callable, Tuple

#: Environment variables that carry the locale, in the priority order ``locale.getdefaultlocale()``
#: consulted — so reading them reproduces its result without the deprecated call.
_LOCALE_ENV_VARS = ("LC_ALL", "LC_CTYPE", "LANG", "LANGUAGE")

#: Where Linux distributions describe themselves, in the lookup order of ``os-release(5)``.
_OS_RELEASE_PATHS = ("/etc/os-release", "/usr/lib/os-release")

#: The first Windows 10.0 build that is Windows 11; Python before 3.12 reports it as "10".
_WINDOWS_11_FIRST_BUILD = 22000

#: Firmware defaults that nobody replaced, typical of home-built PCs; compared lowercase.
_FIRMWARE_PLACEHOLDERS = frozenset(
    {
        "to be filled by o.e.m.",
        "system manufacturer",
        "system product name",
        "default string",
        "not applicable",
        "not specified",
        "o.e.m.",
        "none",
        "0123456789",
    }
)


def _read_text(path: str) -> str:
    """The stripped contents of a small text file, or ``""`` if it can't be read."""
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            return f.read().strip().strip("\x00").strip()
    except OSError:
        return ""


def _os_release() -> dict:
    """The fields of the first readable os-release file. ``platform.freedesktop_os_release`` would
    do this, but only on Python 3.10+."""
    for path in _OS_RELEASE_PATHS:
        text = _read_text(path)
        if not text:
            continue
        info = {}
        for line in text.splitlines():
            key, sep, value = line.strip().partition("=")
            if not sep or key.startswith("#"):
                continue
            try:
                words = shlex.split(value)  # values may be quoted and escaped, shell style
            except ValueError:
                continue
            info[key] = words[0] if words else ""
        return info
    return {}


def _linux_description() -> str:
    """``NAME VERSION_ID`` from os-release (e.g. ``"Ubuntu 22.04"``), else the kernel release."""
    info = _os_release()
    name = info.get("NAME", "")
    if name:
        return f"{name} {info.get('VERSION_ID', '')}".strip()
    return f"Linux {platform.release()}".strip()


def _windows_description() -> str:
    release, version, _, _ = platform.win32_ver()
    build = version.split(".")[2] if version.count(".") >= 2 else ""
    if release == "10" and build.isdigit() and int(build) >= _WINDOWS_11_FIRST_BUILD:
        release = "11"
    return f"Windows {release}".strip()


def platform_name() -> str:
    """A coarse OS family name, the analogue of the Android SDK's ``"Android"`` PLATFORM value."""
    system = platform.system()
    return {"Darwin": "macOS", "": "Unknown"}.get(system, system)


def os_description() -> str:
    """The marketed OS name and version, like the Android SDK's ``"Android 14 (API 34)"``: e.g.
    ``"Windows 11"``, ``"macOS 14.5"``, ``"Ubuntu 22.04"``, or ``""`` if unknown."""
    system = platform.system()
    try:
        if system == "Windows":
            return _windows_description()
        if system == "Darwin":
            return f"macOS {platform.mac_ver()[0]}".strip()
        if system == "Linux":
            return _linux_description()
    except Exception:
        return ""
    return f"{system} {platform.release()}".strip()


def _is_placeholder(value: str) -> bool:
    return value.strip().lower() in _FIRMWARE_PLACEHOLDERS


def _maker_and_model(
    read: Callable[[str], str], system_keys: Tuple[str, str], board_keys: Tuple[str, str]
) -> Tuple[str, str]:
    """The system manufacturer and model, or the motherboard's when either is a firmware placeholder:
    a home-built PC leaves the system fields at defaults, but the board maker fills in its own (e.g.
    ``"ASUSTeK COMPUTER INC. ROG STRIX B550-F GAMING"``)."""
    maker, model = read(system_keys[0]), read(system_keys[1])
    if _is_placeholder(maker) or _is_placeholder(model):
        maker, model = read(board_keys[0]), read(board_keys[1])
    return maker, model


def _windows_bios_value(name: str) -> str:
    import winreg

    with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, r"HARDWARE\DESCRIPTION\System\BIOS") as key:
        return str(winreg.QueryValueEx(key, name)[0]).strip()


def _linux_dmi_value(name: str) -> str:
    return _read_text(f"/sys/class/dmi/id/{name}")


def _mac_hardware_model() -> str:
    """The ``hw.model`` sysctl (e.g. ``"MacBookPro18,3"``), which the iOS SDK reads as ``hw.machine``."""
    import ctypes.util  # also binds ctypes

    libc = ctypes.CDLL(ctypes.util.find_library("c"))
    size = ctypes.c_size_t()
    if libc.sysctlbyname(b"hw.model", None, ctypes.byref(size), None, 0) != 0 or not size.value:
        return ""
    buf = ctypes.create_string_buffer(size.value)
    if libc.sysctlbyname(b"hw.model", buf, ctypes.byref(size), None, 0) != 0:
        return ""
    return buf.value.decode("utf-8", "replace").strip()


def device_type() -> str:
    """The manufacturer and model, like the Android SDK's ``"Google Pixel 8"`` and the iOS SDK's
    ``"Apple iPhone15,3"``: e.g. ``"Apple MacBookPro18,3"``, ``"LENOVO 20XW0055US"``, or ``""``."""
    system = platform.system()
    # Only Windows and Linux run on home-built PCs with unfilled firmware; a Mac's model comes from
    # Apple and there is no motherboard field to fall back to.
    try:
        if system == "Windows":
            maker, model = _maker_and_model(
                _windows_bios_value,
                ("SystemManufacturer", "SystemProductName"),
                ("BaseBoardManufacturer", "BaseBoardProduct"),
            )
        elif system == "Darwin":
            maker, model = "Apple", _mac_hardware_model()
        elif system == "Linux":
            # DMI on PCs and most servers; ARM boards such as a Raspberry Pi have a device-tree model.
            maker, model = _maker_and_model(
                _linux_dmi_value, ("sys_vendor", "product_name"), ("board_vendor", "board_name")
            )
            if not model:
                maker, model = "", _read_text("/proc/device-tree/model")
        else:
            return ""
    except Exception:
        return ""
    maker = "" if _is_placeholder(maker) else maker
    return "" if not model or _is_placeholder(model) else f"{maker} {model}".strip()


def system_language() -> str:
    """The host's primary language subtag (e.g. ``"en"``), or ``""`` if it cannot be determined.

    Deliberately avoids ``locale.getdefaultlocale()`` (deprecated in 3.11, removed in 3.15) and never
    calls ``locale.setlocale()`` — an analytics SDK must not mutate the host process's global locale.
    It reads the locale the way each platform exposes it: the process locale if the app configured
    one, otherwise the POSIX ``LC_*`` / ``LANG`` environment variables, otherwise the Windows API.
    """
    raw = _detect_locale_name()
    if not raw:
        return ""
    # Normalise "en_US.UTF-8" / "en-US" / "de_DE@euro" / "en_US:en" -> "en".
    primary = raw.replace("-", "_").split(":", 1)[0]
    return primary.split(".", 1)[0].split("@", 1)[0].split("_", 1)[0].lower()


def _detect_locale_name() -> str:
    """Best-effort raw locale name (e.g. ``"en_US.UTF-8"``), or ``""``. Never raises."""
    # 1) The process locale — but only if the host actually configured one. An unconfigured locale
    #    reports the "C"/"POSIX" default, which says nothing about the user's language.
    try:
        name = locale.getlocale()[0]
    except Exception:
        # getlocale() raises ValueError on an unparseable locale; stay defensive so nothing here
        # can propagate out of the launch burst.
        name = None
    if name and name.upper() not in ("C", "POSIX"):
        return name

    # 2) POSIX: the same environment variables getdefaultlocale() read.
    for var in _LOCALE_ENV_VARS:
        value = os.environ.get(var)
        if value and value.upper() not in ("C", "POSIX"):
            return value

    # 3) Windows: env vars are usually unset, so ask the OS directly.
    if sys.platform == "win32":
        return _windows_locale_name()

    return ""


def _windows_locale_name() -> str:
    """The Windows user-default locale (e.g. ``"en-US"``), or ``""``. Never raises."""
    try:
        import ctypes

        buffer = ctypes.create_unicode_buffer(85)  # LOCALE_NAME_MAX_LENGTH
        if ctypes.windll.kernel32.GetUserDefaultLocaleName(buffer, len(buffer)):  # type: ignore[attr-defined]
            return buffer.value or ""
    except Exception:
        return ""
    return ""


def ram_size_mb() -> int:
    """Total physical RAM in MB, or 0 if it cannot be determined without third-party deps."""
    # POSIX (Linux, macOS): sysconf pages * page size.
    try:
        pages = os.sysconf("SC_PHYS_PAGES")
        page_size = os.sysconf("SC_PAGE_SIZE")
        if pages > 0 and page_size > 0:
            return int(pages * page_size // (1024 * 1024))
    except (ValueError, AttributeError, OSError):
        pass

    # Windows: GlobalMemoryStatusEx via ctypes.
    try:
        import ctypes

        class _MemoryStatusEx(ctypes.Structure):
            _fields_ = [
                ("dwLength", ctypes.c_ulong),
                ("dwMemoryLoad", ctypes.c_ulong),
                ("ullTotalPhys", ctypes.c_ulonglong),
                ("ullAvailPhys", ctypes.c_ulonglong),
                ("ullTotalPageFile", ctypes.c_ulonglong),
                ("ullAvailPageFile", ctypes.c_ulonglong),
                ("ullTotalVirtual", ctypes.c_ulonglong),
                ("ullAvailVirtual", ctypes.c_ulonglong),
                ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
            ]

        stat = _MemoryStatusEx()
        stat.dwLength = ctypes.sizeof(_MemoryStatusEx)
        if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(stat)):  # type: ignore[attr-defined]
            return int(stat.ullTotalPhys // (1024 * 1024))
    except Exception:
        pass

    return 0
