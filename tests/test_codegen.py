"""Tests for the public KeewanoCodegen reporting bridge (id-range guard + typed dispatch)."""

import importlib.util
import os
import struct
import tempfile
import unittest

from keewano_sdk import KeewanoCodegen
from keewano_sdk import sdk as sdkmod
from keewano_sdk.internal import guid
from keewano_sdk.internal.consent import UserConsentState
from keewano_sdk.internal.dispatcher import KEventDispatcher
from keewano_sdk.internal.events import KEvents


def _hdr(body, off):
    ts, eid = struct.unpack_from("<IH", body, off)
    return ts, eid, off + 6


def _string(body, off):
    length, shift = 0, 0
    while True:
        byte = body[off]
        off += 1
        length |= (byte & 0x7F) << shift
        if not (byte & 0x80):
            break
        shift += 7
    return body[off : off + length].decode("utf-8"), off + length


def _load_generated_sample():
    """Loads the codegen's real output, ``sample/keewano_custom_events.py``."""
    path = os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "sample", "keewano_custom_events.py"
    )
    spec = importlib.util.spec_from_file_location("keewano_custom_events_under_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class KeewanoCodegenTest(unittest.TestCase):
    def setUp(self):
        self._dir = tempfile.mkdtemp()
        self._d = KEventDispatcher(
            working_directory=self._dir,
            endpoint="http://127.0.0.1:1/unused",
            app_secret="tok",
            initial_consent=UserConsentState.NOT_REQUIRED,
            install_id=guid.new_guid(),
            initial_entity_id=guid.EMPTY,
            data_session_id=guid.new_guid(),
            sdk_version="1.0.0",
        )
        self._prev = sdkmod._dispatcher
        sdkmod._dispatcher = self._d  # the bridge routes through sdk._with_dispatcher

    def tearDown(self):
        sdkmod._dispatcher = self._prev
        self._d.stop()

    def _body(self):
        return self._d._in_batch.data.to_bytes()

    def test_ids_outside_custom_range_are_dropped(self):
        with self.assertLogs("keewano_sdk", level="ERROR"):
            KeewanoCodegen.report_custom_event_str(KEvents.CUSTOM_EVENT_ID_MIN - 1, "x")  # below floor
        with self.assertLogs("keewano_sdk", level="ERROR"):
            KeewanoCodegen.report_custom_event_str(0x1_0000, "x")  # above 65535
        self.assertEqual(self._body(), b"")  # nothing written

    def test_each_typed_entry_point_emits_expected_payload(self):
        KeewanoCodegen.report_custom_event_str(2500, "hi")
        KeewanoCodegen.report_custom_event_uint(2501, 7)
        KeewanoCodegen.report_custom_event_int(2502, -5)
        KeewanoCodegen.report_custom_event_bool(2503, True)
        KeewanoCodegen.report_custom_event_float(2504, 1.5)
        KeewanoCodegen.report_custom_event(2505)
        body = self._body()

        off = 0
        _ts, eid, off = _hdr(body, off)
        s, off = _string(body, off)
        self.assertEqual((eid, s), (2500, "hi"))
        _ts, eid, off = _hdr(body, off)
        (v,) = struct.unpack_from("<I", body, off)
        off += 4
        self.assertEqual((eid, v), (2501, 7))
        _ts, eid, off = _hdr(body, off)
        (v,) = struct.unpack_from("<i", body, off)
        off += 4
        self.assertEqual((eid, v), (2502, -5))
        _ts, eid, off = _hdr(body, off)
        flag = body[off]
        off += 1
        self.assertEqual((eid, flag), (2503, 2))  # True -> 2
        _ts, eid, off = _hdr(body, off)
        (f,) = struct.unpack_from("<f", body, off)
        off += 4
        self.assertEqual(eid, 2504)
        self.assertAlmostEqual(f, 1.5, places=5)
        _ts, eid, off = _hdr(body, off)
        self.assertEqual((eid, off), (2505, len(body)))  # no payload

    def test_uint_negative_is_dropped(self):
        with self.assertLogs("keewano_sdk", level="ERROR"):
            KeewanoCodegen.report_custom_event_uint(2500, -1)
        self.assertEqual(self._body(), b"")

    def test_int_out_of_range_and_non_int_are_dropped(self):
        from keewano_sdk import sdk as sdkmod

        with self.assertLogs("keewano_sdk", level="ERROR"):
            KeewanoCodegen.report_custom_event_int(2500, sdkmod.MAX_INT32 + 1)  # would wrap on the wire
        with self.assertLogs("keewano_sdk", level="ERROR"):
            KeewanoCodegen.report_custom_event_int(2500, sdkmod.MIN_INT32 - 1)
        with self.assertLogs("keewano_sdk", level="ERROR"):
            KeewanoCodegen.report_custom_event_int(2500, 1.5)  # would raise at the wire writer
        self.assertEqual(self._body(), b"")  # nothing written for any of them

    def test_int_at_int32_bounds_is_written(self):
        KeewanoCodegen.report_custom_event_int(2500, sdkmod.MIN_INT32)
        KeewanoCodegen.report_custom_event_int(2500, sdkmod.MAX_INT32)
        body = self._body()
        _ts, _eid, off = _hdr(body, 0)
        _ts, _eid, second = _hdr(body, off + 4)
        self.assertEqual(
            struct.unpack_from("<i", body, off) + struct.unpack_from("<i", body, second), (-(2**31), 2**31 - 1)
        )

    def test_generated_int_wrapper_writes_int32(self):
        _load_generated_sample().report_score_delta(-5)
        _ts, eid, off = _hdr(self._body(), 0)
        self.assertEqual((eid, self._body()[off:]), (2502, b"\xfb\xff\xff\xff"))

    def test_generated_float_wrapper_writes_float32(self):
        _load_generated_sample().report_difficulty_multiplier(1.25)
        _ts, eid, off = _hdr(self._body(), 0)
        self.assertEqual((eid, self._body()[off:]), (2503, b"\x00\x00\xa0\x3f"))

    def test_float_at_float32_max_is_written(self):
        KeewanoCodegen.report_custom_event_float(2500, 3.4028234663852886e38)
        _ts, _eid, off = _hdr(self._body(), 0)
        self.assertEqual(self._body()[off:], b"\xff\xff\x7f\x7f")

    def test_float_non_finite_is_dropped_but_negative_allowed(self):
        for bad in (float("nan"), float("inf"), float("-inf")):
            with self.assertLogs("keewano_sdk", level="ERROR"):
                KeewanoCodegen.report_custom_event_float(2500, bad)
        self.assertEqual(self._body(), b"")
        KeewanoCodegen.report_custom_event_float(2500, -2.5)  # finite negative is fine
        _ts, eid, off = _hdr(self._body(), 0)
        self.assertEqual(eid, 2500)

    def test_float_non_number_and_bool_are_dropped_int_allowed(self):
        for bad in ("1.5", None, True):  # str/None would crash math.isfinite; bool must not pass as 1.0
            with self.assertLogs("keewano_sdk", level="ERROR"):
                KeewanoCodegen.report_custom_event_float(2500, bad)
        self.assertEqual(self._body(), b"")
        KeewanoCodegen.report_custom_event_float(2500, 3)  # int serializes cleanly as a float
        _ts, eid, off = _hdr(self._body(), 0)
        (f,) = struct.unpack_from("<f", self._body(), off)
        self.assertEqual((eid, f), (2500, 3.0))

    def test_float_out_of_float32_range_is_dropped(self):
        # A finite Python double beyond 32-bit float range would overflow struct.pack('<f') and crash
        # the report call without this guard.
        # 10**400 is beyond double range, so math.isfinite() would raise on it — the float32 check
        # must run first so this is dropped, not crashed.
        for bad in (1e300, -1e300, 3.5e38, 10**400):
            with self.assertLogs("keewano_sdk", level="ERROR"):
                KeewanoCodegen.report_custom_event_float(2500, bad)
        self.assertEqual(self._body(), b"")  # nothing written

    def test_str_blank_is_dropped(self):
        with self.assertLogs("keewano_sdk", level="ERROR"):
            KeewanoCodegen.report_custom_event_str(2500, "   ")
        self.assertEqual(self._body(), b"")

    def test_ushort_pair_emits_two_uint16(self):
        KeewanoCodegen.report_custom_event_ushort_pair(2500, 1920, 1080)
        body = self._body()
        _ts, eid, off = _hdr(body, 0)
        x, y = struct.unpack_from("<HH", body, off)
        self.assertEqual((eid, x, y), (2500, 1920, 1080))

    def test_ushort_pair_out_of_range_is_dropped(self):
        with self.assertLogs("keewano_sdk", level="ERROR"):
            KeewanoCodegen.report_custom_event_ushort_pair(2500, 70000, 5)  # x > 65535
        with self.assertLogs("keewano_sdk", level="ERROR"):
            KeewanoCodegen.report_custom_event_ushort_pair(2500, 5, -1)  # y < 0
        self.assertEqual(self._body(), b"")


if __name__ == "__main__":
    unittest.main()
