"""Unit tests for best-effort host introspection.

These are environment-dependent, so the contract is: never raise, always return the right type,
and map known values correctly. Exact values (RAM, language) are not asserted.
"""

import unittest
from unittest import mock

from keewano_sdk.internal import environment


class EnvironmentTest(unittest.TestCase):
    def test_platform_name_maps_darwin(self):
        with mock.patch.object(environment.platform, "system", return_value="Darwin"):
            self.assertEqual(environment.platform_name(), "macOS")

    def test_platform_name_passthrough_and_unknown(self):
        with mock.patch.object(environment.platform, "system", return_value="Linux"):
            self.assertEqual(environment.platform_name(), "Linux")
        with mock.patch.object(environment.platform, "system", return_value=""):
            self.assertEqual(environment.platform_name(), "Unknown")

    def _on(self, system):
        return mock.patch.object(environment.platform, "system", return_value=system)

    def _files(self, contents):
        """Stubs file reads: ``contents`` maps a path to its text; any other path is unreadable."""
        return mock.patch.object(environment, "_read_text", side_effect=lambda p: contents.get(p, ""))

    def test_os_description_on_windows_tells_11_from_10_by_build(self):
        # Python before 3.12 reports Windows 11 as release "10"; the build number tells them apart.
        cases = [
            (("10", "10.0.22631", "", ""), "Windows 11"),
            (("10", "10.0.19045", "", ""), "Windows 10"),
            (("11", "10.0.22631", "", ""), "Windows 11"),
            (("10", "", "", ""), "Windows 10"),
        ]
        for win32_ver, expected in cases:
            with self._on("Windows"), mock.patch.object(environment.platform, "win32_ver", return_value=win32_ver):
                self.assertEqual(environment.os_description(), expected, win32_ver)

    def test_os_description_on_macos_is_the_marketed_version_not_the_kernel(self):
        with self._on("Darwin"), mock.patch.object(
            environment.platform, "mac_ver", return_value=("14.5", ("", "", ""), "arm64")
        ), mock.patch.object(environment.platform, "release", return_value="23.5.0"):
            self.assertEqual(environment.os_description(), "macOS 14.5")

    def test_os_description_on_linux_is_the_distribution_from_os_release(self):
        os_release = '# comment\nNAME="Ubuntu"\nVERSION_ID="22.04"\nPRETTY_NAME="Ubuntu 22.04.4 LTS"\nID=ubuntu\n'
        with self._on("Linux"), self._files({"/etc/os-release": os_release}):
            self.assertEqual(environment.os_description(), "Ubuntu 22.04")
        # /usr/lib/os-release is the fallback; a rolling release has no VERSION_ID.
        with self._on("Linux"), self._files({"/usr/lib/os-release": 'NAME="Arch Linux"\nID=arch\n'}):
            self.assertEqual(environment.os_description(), "Arch Linux")

    def test_os_description_on_linux_without_os_release_falls_back_to_the_kernel(self):
        with self._on("Linux"), self._files({}), mock.patch.object(
            environment.platform, "release", return_value="6.8.0"
        ):
            self.assertEqual(environment.os_description(), "Linux 6.8.0")

    def test_os_description_never_raises(self):
        with self._on("Windows"), mock.patch.object(environment.platform, "win32_ver", side_effect=OSError("boom")):
            self.assertEqual(environment.os_description(), "")

    def test_device_type_on_windows_is_the_bios_manufacturer_and_model(self):
        values = {"SystemManufacturer": "LENOVO", "SystemProductName": "20XW0055US"}
        with self._on("Windows"), mock.patch.object(environment, "_windows_bios_value", side_effect=values.get):
            self.assertEqual(environment.device_type(), "LENOVO 20XW0055US")

    def test_device_type_on_macos_is_apple_and_the_hardware_model(self):
        with self._on("Darwin"), mock.patch.object(environment, "_mac_hardware_model", return_value="MacBookPro18,3"):
            self.assertEqual(environment.device_type(), "Apple MacBookPro18,3")

    def test_device_type_on_linux_reads_dmi_then_the_device_tree(self):
        dmi = {"/sys/class/dmi/id/sys_vendor": "Dell Inc.", "/sys/class/dmi/id/product_name": "XPS 13 9310"}
        with self._on("Linux"), self._files(dmi):
            self.assertEqual(environment.device_type(), "Dell Inc. XPS 13 9310")
        pi = {"/proc/device-tree/model": "Raspberry Pi 4 Model B Rev 1.4"}
        with self._on("Linux"), self._files(pi):
            self.assertEqual(environment.device_type(), "Raspberry Pi 4 Model B Rev 1.4")

    def test_device_type_on_a_home_built_windows_pc_falls_back_to_the_motherboard(self):
        values = {
            "SystemManufacturer": "System manufacturer",
            "SystemProductName": "System Product Name",
            "BaseBoardManufacturer": "ASUSTeK COMPUTER INC.",
            "BaseBoardProduct": "ROG STRIX B550-F GAMING",
        }
        with self._on("Windows"), mock.patch.object(environment, "_windows_bios_value", side_effect=values.get):
            self.assertEqual(environment.device_type(), "ASUSTeK COMPUTER INC. ROG STRIX B550-F GAMING")

    def test_device_type_on_a_home_built_linux_pc_falls_back_to_the_motherboard(self):
        dmi = {
            "/sys/class/dmi/id/sys_vendor": "To Be Filled By O.E.M.",
            "/sys/class/dmi/id/product_name": "To Be Filled By O.E.M.",
            "/sys/class/dmi/id/board_vendor": "ASRock",
            "/sys/class/dmi/id/board_name": "B550M Pro4",
        }
        with self._on("Linux"), self._files(dmi):
            self.assertEqual(environment.device_type(), "ASRock B550M Pro4")

    def test_device_type_falls_back_when_only_the_model_is_a_placeholder(self):
        # The pair is replaced together, so a real maker is never joined to another field's model.
        values = {
            "SystemManufacturer": "Micro-Star International Co., Ltd.",
            "SystemProductName": "To be filled by O.E.M.",
            "BaseBoardManufacturer": "Micro-Star International Co., Ltd.",
            "BaseBoardProduct": "MAG B550 TOMAHAWK (MS-7C91)",
        }
        with self._on("Windows"), mock.patch.object(environment, "_windows_bios_value", side_effect=values.get):
            self.assertEqual(
                environment.device_type(), "Micro-Star International Co., Ltd. MAG B550 TOMAHAWK (MS-7C91)"
            )

    def test_device_type_is_empty_when_every_field_is_a_placeholder(self):
        values = {
            "SystemManufacturer": "Default string",
            "SystemProductName": "Default string",
            "BaseBoardManufacturer": "Default string",
            "BaseBoardProduct": "DEFAULT STRING",
        }
        with self._on("Windows"), mock.patch.object(environment, "_windows_bios_value", side_effect=values.get):
            self.assertEqual(environment.device_type(), "")
        # A placeholder maker is dropped and the real model kept.
        values["BaseBoardProduct"] = "B450M DS3H"
        with self._on("Windows"), mock.patch.object(environment, "_windows_bios_value", side_effect=values.get):
            self.assertEqual(environment.device_type(), "B450M DS3H")

    def test_device_type_is_empty_when_unknown(self):
        with self._on("Linux"), self._files({}):
            self.assertEqual(environment.device_type(), "")
        with self._on("FreeBSD"):
            self.assertEqual(environment.device_type(), "")
        with self._on("Windows"), mock.patch.object(environment, "_windows_bios_value", side_effect=OSError("boom")):
            self.assertEqual(environment.device_type(), "")

    def test_read_text_strips_nul_and_whitespace_and_never_raises(self):
        with mock.patch("builtins.open", mock.mock_open(read_data="Raspberry Pi 4\x00\n")):
            self.assertEqual(environment._read_text("/proc/device-tree/model"), "Raspberry Pi 4")
        self.assertEqual(environment._read_text("/no/such/file"), "")

    def test_real_host_values_are_strings_and_never_raise(self):
        self.assertIsInstance(environment.os_description(), str)
        self.assertIsInstance(environment.device_type(), str)

    def test_system_language_returns_str_and_never_raises(self):
        self.assertIsInstance(environment.system_language(), str)
        # Even if the process locale lookup blows up and there is no usable env var, it returns "".
        with mock.patch.object(environment.locale, "getlocale", side_effect=Exception("boom")), mock.patch.dict(
            environment.os.environ, {v: "" for v in environment._LOCALE_ENV_VARS}, clear=False
        ), mock.patch.object(environment.sys, "platform", "linux"):
            self.assertEqual(environment.system_language(), "")

    def test_system_language_uses_process_locale_when_set(self):
        with mock.patch.object(environment.locale, "getlocale", return_value=("en_US", "UTF-8")):
            self.assertEqual(environment.system_language(), "en")

    def test_system_language_emits_no_deprecation_warning(self):
        # Directly guards the 3.15 concern: locale.getdefaultlocale() would warn now and be gone then.
        import warnings

        with warnings.catch_warnings():
            warnings.simplefilter("error", DeprecationWarning)
            self.assertIsInstance(environment.system_language(), str)

    def test_system_language_falls_back_to_env_vars(self):
        # No process locale configured ("C"): the LC_*/LANG env vars are consulted, in priority order.
        with mock.patch.object(environment.locale, "getlocale", return_value=("C", None)), mock.patch.object(
            environment.sys, "platform", "linux"
        ):
            with mock.patch.dict(
                environment.os.environ, {"LC_ALL": "", "LC_CTYPE": "", "LANG": "fr_FR.UTF-8"}, clear=False
            ):
                self.assertEqual(environment.system_language(), "fr")
            # LC_ALL wins over LANG.
            with mock.patch.dict(environment.os.environ, {"LC_ALL": "de_DE.UTF-8", "LANG": "fr_FR.UTF-8"}, clear=False):
                self.assertEqual(environment.system_language(), "de")
            # A bare "C"/"POSIX" env value is ignored (it is not a real user language).
            with mock.patch.dict(environment.os.environ, {v: "" for v in environment._LOCALE_ENV_VARS}, clear=False):
                with mock.patch.dict(environment.os.environ, {"LANG": "C"}, clear=False):
                    self.assertEqual(environment.system_language(), "")

    def test_system_language_normalises_windows_hyphen_form(self):
        with mock.patch.object(environment.locale, "getlocale", return_value=("C", None)), mock.patch.object(
            environment.sys, "platform", "win32"
        ), mock.patch.object(environment, "_windows_locale_name", return_value="en-US"), mock.patch.dict(
            environment.os.environ, {v: "" for v in environment._LOCALE_ENV_VARS}, clear=False
        ):
            self.assertEqual(environment.system_language(), "en")

    def test_ram_size_mb_is_nonnegative_int(self):
        ram = environment.ram_size_mb()
        self.assertIsInstance(ram, int)
        self.assertGreaterEqual(ram, 0)


if __name__ == "__main__":
    unittest.main()
