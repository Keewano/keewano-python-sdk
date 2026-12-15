"""Unit tests for KEventDispatcher: event encoding, local state, and the background send loop."""

import os
import struct
import sys
import tempfile
import time
import threading
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from mockserver import MockIngress, wait_until  # noqa: E402

import keewano_sdk.internal.dispatcher as disp_mod  # noqa: E402
from keewano_sdk import KeewanoConfig  # noqa: E402
from keewano_sdk import sdk as sdkmod  # noqa: E402
from keewano_sdk.internal import guid, serializer  # noqa: E402
from keewano_sdk.internal.batch import KBatch  # noqa: E402
from keewano_sdk.internal.consent import UserConsentState  # noqa: E402
from keewano_sdk.internal.custom_event_set import CustomEventSet  # noqa: E402
from keewano_sdk.internal.dispatcher import (  # noqa: E402
    MAX_BATCH_ATTEMPTS,
    MAX_EVENT_STRING_CHARS,
    MAX_ITEMS_PER_EVENT,
    KEventDispatcher,
    _PendingBatchInfo,
)
from keewano_sdk.internal.events import KBatchDropReason, KEvents  # noqa: E402
from keewano_sdk.internal.network import SendResult  # noqa: E402
from keewano_sdk.internal.storage import KStorage, EntityIdentifiers  # noqa: E402
from keewano_sdk.item import Item  # noqa: E402


class _FakeTransport:
    """Substitutable transport so retry logic can be driven without real HTTP or timing."""

    def __init__(self, result):
        self.result = result
        self.send_calls = 0
        self.throttle_wait_ms = None

    def send_batch(self, batch, test_user):
        self.send_calls += 1
        return self.result

    def get_custom_event_ids(self, ce_version):
        from keewano_sdk.internal.network import CustomEventLookup

        return CustomEventLookup(has_mapping=True, need_to_register=False)

    def register_custom_events(self, version, event_count, gzip_data):
        return SendResult.ACCEPTED

    def close(self):
        pass


def _make_dispatcher(
    work_dir,
    endpoint="http://127.0.0.1:1/base",
    consent=UserConsentState.NOT_REQUIRED,
    ce_set=None,
    disk_usage_limit=None,
    install_id=guid.from_uint64(11),
    data_session_id=guid.from_uint64(33),
):
    kwargs = dict(
        working_directory=work_dir,
        endpoint=endpoint,
        app_secret="tok",
        initial_consent=consent,
        install_id=install_id,
        initial_entity_id=guid.EMPTY,
        data_session_id=data_session_id,
        sdk_version="1.0.0",
        custom_event_set=ce_set,
    )
    if disk_usage_limit is not None:
        kwargs["disk_usage_limit"] = disk_usage_limit
    return KEventDispatcher(**kwargs)


# --- tiny event-stream reader (little-endian, matching the wire format) ---


def _hdr(body, off):
    ts, eid = struct.unpack_from("<IH", body, off)
    return ts, eid, off + 6


def _u32(body, off):
    return struct.unpack_from("<I", body, off)[0], off + 4


def _i32(body, off):
    return struct.unpack_from("<i", body, off)[0], off + 4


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


class DispatcherEncodingTest(unittest.TestCase):
    """Encoding tests read _in_batch directly; events are tiny so nothing flushes to the network."""

    def setUp(self):
        self._dir = tempfile.mkdtemp()
        self._disp = _make_dispatcher(self._dir)

    def tearDown(self):
        self._disp.stop()

    def _body(self):
        return self._disp._in_batch.data.to_bytes()

    def test_plain_event_header_only(self):
        self._disp.add_event(KEvents.LOW_MEM_WARNING)
        body = self._body()
        ts, eid, off = _hdr(body, 0)
        self.assertEqual(eid, KEvents.LOW_MEM_WARNING)
        self.assertEqual(off, len(body))  # no params
        self.assertGreater(ts, 0)

    def test_batch_start_time_set_on_first_event(self):
        self.assertEqual(self._disp._in_batch.data.length, 0)
        self._disp.add_event_str(KEvents.BUTTON_CLICK, "Play")
        ts, _eid, _off = _hdr(self._body(), 0)
        self.assertEqual(self._disp._in_batch.batch_start_time, ts)

    def test_str_uint_int_ushortpair_encodings(self):
        self._disp.add_event_str(KEvents.BUTTON_CLICK, "Play")
        self._disp.add_event_uint(KEvents.RAM_SIZE, 4096)
        self._disp.add_event_int(KEvents.RAM_SIZE, -5)
        self._disp.add_event_ushort_pair(KEvents.SCREEN_RESOLUTION, 1920, 1080)
        body = self._body()

        _ts, eid, off = _hdr(body, 0)
        self.assertEqual(eid, KEvents.BUTTON_CLICK)
        s, off = _string(body, off)
        self.assertEqual(s, "Play")

        _ts, eid, off = _hdr(body, off)
        val, off = _u32(body, off)
        self.assertEqual((eid, val), (KEvents.RAM_SIZE, 4096))

        _ts, eid, off = _hdr(body, off)
        val, off = _i32(body, off)
        self.assertEqual((eid, val), (KEvents.RAM_SIZE, -5))

        _ts, eid, off = _hdr(body, off)
        x, y = struct.unpack_from("<HH", body, off)
        self.assertEqual((eid, x, y), (KEvents.SCREEN_RESOLUTION, 1920, 1080))

    def test_assign_entity_id_writes_event_and_updates_batch(self):
        uid = guid.from_uint64(777)
        self._disp.assign_entity_id(uid)
        self.assertEqual(self._disp._in_batch.entity_id, uid)
        self.assertEqual(self._disp._entity_id, uid)
        _ts, eid, _off = _hdr(self._body(), 0)
        self.assertEqual(eid, KEvents.USER_ID_ASSIGNED)

    def test_ab_test_group_writes_string_and_byte(self):
        self._disp.assign_to_ab_test_group("shop_layout", chr(200))  # a single char -> one wire byte
        body = self._body()
        _ts, eid, off = _hdr(body, 0)
        name, off = _string(body, off)
        self.assertEqual((eid, name), (KEvents.AB_TEST_ASSIGNMENT, "shop_layout"))
        self.assertEqual(body[off : off + 1], bytes([200]))  # a single raw byte, no length prefix

    def test_item_exchange_encodes_from_and_to_lists(self):
        self._disp.report_item_exchange("shop", [Item("coins", 100)], [Item("sword", 1), Item("shield", 2)])
        body = self._body()
        _ts, eid, off = _hdr(body, 0)
        self.assertEqual(eid, KEvents.ITEMS_EXCHANGE)
        loc, off = _string(body, off)
        self.assertEqual(loc, "shop")
        # from list
        count, off = _i32(body, off)
        self.assertEqual(count, 1)
        name, off = _string(body, off)
        qty, off = _u32(body, off)
        self.assertEqual((name, qty), ("coins", 100))
        # to list
        count, off = _i32(body, off)
        self.assertEqual(count, 2)
        n1, off = _string(body, off)
        q1, off = _u32(body, off)
        n2, off = _string(body, off)
        q2, off = _u32(body, off)
        self.assertEqual([(n1, q1), (n2, q2)], [("sword", 1), ("shield", 2)])

    def test_purchase_usd_writes_three_tagged_events(self):
        self._disp.report_in_app_purchase_usd("gems_100", 499)
        body = self._body()
        ids = []
        off = 0
        # event 1: PURCHASE_TIMESTAMP + uint32
        _ts, eid, off = _hdr(body, off)
        _v, off = _u32(body, off)
        ids.append(eid)
        # event 2: PURCHASE_PRODUCT_ID + string
        _ts, eid, off = _hdr(body, off)
        s, off = _string(body, off)
        ids.append(eid)
        # event 3: PURCHASE_PRODUCT_PRICE_USD_CENTS + uint32
        _ts, eid, off = _hdr(body, off)
        price, off = _u32(body, off)
        ids.append(eid)
        self.assertEqual(
            ids, [KEvents.PURCHASE_TIMESTAMP, KEvents.PURCHASE_PRODUCT_ID, KEvents.PURCHASE_PRODUCT_PRICE_USD_CENTS]
        )
        self.assertEqual(s, "gems_100")
        self.assertEqual(price, 499)

    def test_purchase_local_currency_writes_currency_and_float(self):
        self._disp.report_in_app_purchase_local("gems_100", 4.99, "EUR")
        body = self._body()
        off = 0
        _ts, eid, off = _hdr(body, off)
        _v, off = _u32(body, off)  # PURCHASE_TIMESTAMP
        self.assertEqual(eid, KEvents.PURCHASE_TIMESTAMP)
        _ts, eid, off = _hdr(body, off)
        product, off = _string(body, off)  # PURCHASE_PRODUCT_ID
        self.assertEqual((eid, product), (KEvents.PURCHASE_PRODUCT_ID, "gems_100"))
        _ts, eid, off = _hdr(body, off)
        currency, off = _string(body, off)  # LOCAL_CURRENCY_NAME
        self.assertEqual((eid, currency), (KEvents.PURCHASE_LOCAL_CURRENCY_NAME, "EUR"))
        _ts, eid, off = _hdr(body, off)  # LOCAL_CURRENCY_AMOUNT
        (amount,) = struct.unpack_from("<f", body, off)
        self.assertEqual(eid, KEvents.PURCHASE_LOCAL_CURRENCY_AMOUNT)
        self.assertAlmostEqual(amount, 4.99, places=5)


class DispatcherLocalStateTest(unittest.TestCase):
    def setUp(self):
        self._dir = tempfile.mkdtemp()

    def test_repeated_onboarding_milestone_is_sent_as_given(self):
        disp = _make_dispatcher(self._dir)
        try:
            disp.report_onboarding_milestone("tut_1")
            disp.report_onboarding_milestone("tut_1")
            body = disp._in_batch.data.to_bytes()
        finally:
            disp.stop()

        names = []
        off = 0
        while off < len(body):
            _ts, _eid, off = _hdr(body, off)
            s, off = _string(body, off)
            names.append(s)
        self.assertEqual(names, ["tut_1", "tut_1"])

    def test_set_test_user_name_persists_to_file(self):
        disp = _make_dispatcher(self._dir)
        try:
            disp.set_test_user_name("qa-bob")
        finally:
            disp.stop()
        with open(os.path.join(self._dir, "test_user.info"), encoding="utf-8") as f:
            self.assertEqual(f.read(), "qa-bob")

    def test_load_unsent_batches_list_parses_and_sorts(self):
        disp = _make_dispatcher(self._dir)
        disp.stop()  # stop first so the send thread can't touch the files we write
        other = guid.from_uint64(99)
        names = ["200_1.kwub", "100_2.kwub", f"100_1_{other.to_bytes().hex()}.kwub", "junk.kwub", "1_2_zz.kwub"]
        for name in names + ["not_a_batch.txt"]:
            with open(os.path.join(self._dir, name), "wb") as f:
                f.write(b"x" * 10)
        listed = disp._load_unsent_batches_list(self._dir)
        order = [(b.batch_end_time, b.batch_num, b.install_id) for b in listed]
        # Sorted, junk ignored; a two-part name an earlier version wrote is this dispatcher's, and renamed so.
        mine = guid.from_uint64(11)
        self.assertEqual(order, [(100, 1, other), (100, 2, mine), (200, 1, mine)])
        self.assertIn(f"200_1_{mine.to_bytes().hex()}.kwub", os.listdir(self._dir))
        self.assertNotIn("200_1.kwub", os.listdir(self._dir))

    def test_a_legacy_batch_that_cannot_be_renamed_waits_for_the_next_load(self):
        disp = _make_dispatcher(self._dir)
        disp.stop()
        with open(os.path.join(self._dir, "200_1.kwub"), "wb") as f:
            f.write(b"x" * 10)
        with mock.patch.object(disp_mod.os, "replace", side_effect=PermissionError):
            with self.assertLogs("keewano_sdk", level="WARNING"):
                self.assertEqual(disp._load_unsent_batches_list(self._dir), [])
        self.assertIn("200_1.kwub", os.listdir(self._dir))

    def test_reduce_storage_size_collapses_when_over_limit(self):
        disp = _make_dispatcher(self._dir)
        disp.stop()  # stop first so the send thread can't race on the files
        from keewano_sdk.internal.batch import KBatch

        infos = []
        for i in range(3):
            b = KBatch(guid.EMPTY, guid.EMPTY, guid.EMPTY)
            b.batch_num = i
            b.batch_end_time = 100 + i
            b.data.write_string("some payload to exceed the drop threshold" * 3)
            info = _PendingBatchInfo(b.batch_end_time, i, guid.EMPTY, 0)
            info.size = serializer.save_to_file(b, disp._batch_filename_for(info))
            infos.append(info)

        total_before = sum(x.size for x in infos)
        # Force a tiny limit so reduction kicks in.
        new_total = disp._reduce_storage_size(infos, top_limit=total_before // 2)
        self.assertLess(new_total, total_before)  # collapsed some batches into drop markers


class DispatcherSendLoopTest(unittest.TestCase):
    def setUp(self):
        self._dir = tempfile.mkdtemp()

    def _kwub_files(self):
        return [f for f in os.listdir(self._dir) if f.endswith(".kwub")]

    def test_not_required_consent_uploads(self):
        with MockIngress() as srv:
            disp = _make_dispatcher(self._dir, endpoint=srv.endpoint)
            try:
                disp.report_button_click("Play")
                disp.send_now()
                self.assertTrue(wait_until(lambda: len(srv.batch_posts) >= 1))
                self.assertTrue(wait_until(lambda: not self._kwub_files()))  # deleted after upload
            finally:
                disp.stop()

    def test_pending_consent_buffers_then_grant_flushes(self):
        with MockIngress() as srv:
            disp = _make_dispatcher(self._dir, endpoint=srv.endpoint, consent=UserConsentState.PENDING)
            try:
                disp.report_button_click("Play")
                disp.send_now()
                self.assertTrue(wait_until(lambda: self._kwub_files()))  # persisted, not sent
                time.sleep(0.3)
                self.assertEqual(len(srv.batch_posts), 0)
                disp.set_user_consent(True)
                self.assertTrue(wait_until(lambda: len(srv.batch_posts) >= 1))
            finally:
                disp.stop()

    def test_denied_consent_discards_without_sending(self):
        with MockIngress() as srv:
            disp = _make_dispatcher(self._dir, endpoint=srv.endpoint, consent=UserConsentState.DENIED)
            try:
                disp.report_button_click("Play")
                disp.send_now()
                self.assertTrue(wait_until(lambda: not self._kwub_files()))  # discarded
                self.assertEqual(len(srv.batch_posts), 0)
            finally:
                disp.stop()

    def test_offline_retains_batches_on_disk(self):
        disp = _make_dispatcher(self._dir, endpoint="http://127.0.0.1:1/base")  # nothing listening
        try:
            disp.report_button_click("Play")
            disp.send_now()
            self.assertTrue(wait_until(lambda: self._kwub_files()))
            time.sleep(0.3)
            self.assertTrue(self._kwub_files())  # still there; will retry next run
        finally:
            disp.stop()

    def test_custom_events_registered_on_204_then_batch_sent(self):
        ce = CustomEventSet(version=123, event_count=1, gzip_data=b"\x1f\x8bDEFS")
        with MockIngress() as srv:
            srv.set_custom_get_status(204)  # backend needs the mapping
            disp = _make_dispatcher(self._dir, endpoint=srv.endpoint, ce_set=ce)
            try:
                disp.report_button_click("Play")
                disp.send_now()
                self.assertTrue(wait_until(lambda: len(srv.custom_posts) >= 1))
                self.assertTrue(wait_until(lambda: len(srv.batch_posts) >= 1))
                _hdrs, body = srv.custom_posts[0]
                self.assertEqual(body, b"\x1f\x8bDEFS")  # the persisted set, verbatim
            finally:
                disp.stop()

    def test_custom_events_has_mapping_skips_registration(self):
        ce = CustomEventSet(version=55, event_count=1, gzip_data=b"g")
        with MockIngress() as srv:
            srv.set_custom_get_status(200)  # already known
            disp = _make_dispatcher(self._dir, endpoint=srv.endpoint, ce_set=ce)
            try:
                disp.report_button_click("Play")
                disp.send_now()
                self.assertTrue(wait_until(lambda: len(srv.batch_posts) >= 1))
                time.sleep(0.2)
                self.assertEqual(len(srv.custom_posts), 0)  # no registration POST
            finally:
                disp.stop()

    def test_custom_events_missing_set_file_blocks_send(self):
        ce = CustomEventSet(version=99, event_count=1, gzip_data=b"g")
        with MockIngress() as srv:
            srv.set_custom_get_status(204)
            disp = _make_dispatcher(self._dir, endpoint=srv.endpoint, ce_set=ce)
            try:
                os.remove(os.path.join(self._dir, "99.map.gz"))  # simulate lost set file
                disp.report_button_click("Play")
                disp.send_now()
                self.assertTrue(wait_until(lambda: self._kwub_files()))
                time.sleep(0.3)
                self.assertEqual(len(srv.batch_posts), 0)  # cannot register -> batch not sent
            finally:
                disp.stop()

    def _assert_custom_event_throttle_holds_uploads(self, srv, disp):
        disp.report_button_click("Play")
        disp.send_now()
        self.assertTrue(wait_until(lambda: disp._throttled_until > time.monotonic()))
        self.assertTrue(4 < disp._throttled_until - time.monotonic() <= 6)  # Retry-After 5 plus jitter
        requests = (len(srv.get_paths), len(srv.custom_posts))
        disp.send_now()  # a wake-up during the throttle asks nothing of the ingress
        time.sleep(0.3)
        self.assertEqual((len(srv.get_paths), len(srv.custom_posts)), requests)
        self.assertEqual(len(srv.batch_posts), 0)

    def test_throttled_custom_event_lookup_holds_uploads_for_retry_after(self):
        ce = CustomEventSet(version=77, event_count=1, gzip_data=b"g")
        with MockIngress() as srv:
            srv.set_custom_get_status(429, retry_after="5")
            disp = _make_dispatcher(self._dir, endpoint=srv.endpoint, ce_set=ce)
            try:
                self._assert_custom_event_throttle_holds_uploads(srv, disp)
            finally:
                disp.stop()

    def test_throttled_custom_event_registration_holds_uploads_for_retry_after(self):
        ce = CustomEventSet(version=78, event_count=1, gzip_data=b"g")
        with MockIngress() as srv:
            srv.set_custom_get_status(204)
            srv.set_custom_post_status(503, retry_after="5")
            disp = _make_dispatcher(self._dir, endpoint=srv.endpoint, ce_set=ce)
            try:
                self._assert_custom_event_throttle_holds_uploads(srv, disp)
                self.assertEqual(len(srv.custom_posts), 1)
            finally:
                disp.stop()


class DispatcherStringAndItemCapsTest(unittest.TestCase):
    def setUp(self):
        self._dir = tempfile.mkdtemp()
        self._disp = _make_dispatcher(self._dir)
        self._disp.stop()  # stop the send thread so _in_batch is never swapped out from under us

    def test_string_payload_is_capped(self):
        self._disp.add_event_str(KEvents.BUTTON_CLICK, "x" * (MAX_EVENT_STRING_CHARS + 500))
        body = self._disp._in_batch.data.to_bytes()
        _ts, _eid, off = _hdr(body, 0)
        s, _off = _string(body, off)
        self.assertEqual(len(s), MAX_EVENT_STRING_CHARS)

    def test_item_list_is_capped(self):
        items = [Item(f"i{i}", 1) for i in range(MAX_ITEMS_PER_EVENT + 10)]
        self._disp.report_items_reset("loc", items)
        body = self._disp._in_batch.data.to_bytes()
        _ts, _eid, off = _hdr(body, 0)
        _loc, off = _string(body, off)
        count, _off = _i32(body, off)
        self.assertEqual(count, MAX_ITEMS_PER_EVENT)


class DispatcherReliabilityTest(unittest.TestCase):
    def setUp(self):
        self._dir = tempfile.mkdtemp()

    def _kwub_files(self):
        return [f for f in os.listdir(self._dir) if f.endswith(".kwub")]

    def _write_pending_batch(self, disp, end_time=100, num=0):
        b = KBatch(guid.from_uint64(1), guid.EMPTY, guid.EMPTY)
        b.batch_end_time = end_time
        b.batch_num = num
        b.data.write_string("payload")
        info = _PendingBatchInfo(end_time, num, b.install_id, 0)
        path = disp._batch_filename_for(info)
        info.size = serializer.save_to_file(b, path)
        disp._pending_batches_loaded = True
        disp._pending_batches = [info]
        return path

    def _first_event_id(self, path):
        b = KBatch(guid.EMPTY, guid.EMPTY, guid.EMPTY)
        serializer.load_from_file(path, b)
        return struct.unpack_from("<IH", b.data.to_bytes(), 0)[1]

    def test_rejected_head_batch_dropped_after_max_attempts(self):
        disp = _make_dispatcher(self._dir)
        disp.stop()  # drive the send path manually
        disp._network = _FakeTransport(SendResult.REJECTED)
        path = self._write_pending_batch(disp)

        for _ in range(MAX_BATCH_ATTEMPTS - 1):
            disp._send_pending_batches()
            self.assertNotEqual(self._first_event_id(path), KEvents.BATCH_DROPPED)  # still retrying

        disp._send_pending_batches()  # the MAX_BATCH_ATTEMPTS-th refusal
        self.assertEqual(self._first_event_id(path), KEvents.BATCH_DROPPED)  # replaced with a marker

    def test_unreachable_never_counts_toward_drop(self):
        disp = _make_dispatcher(self._dir)
        disp.stop()
        disp._network = _FakeTransport(SendResult.UNREACHABLE)
        path = self._write_pending_batch(disp)

        for _ in range(MAX_BATCH_ATTEMPTS * 3):
            disp._send_pending_batches()
        # An unreachable server is an outage, not a poison batch: the events are preserved forever.
        self.assertNotEqual(self._first_event_id(path), KEvents.BATCH_DROPPED)
        self.assertEqual(disp._head_batch_attempts, 0)

    def test_throttled_never_counts_toward_drop(self):
        disp = _make_dispatcher(self._dir)
        disp.stop()
        ft = _FakeTransport(SendResult.THROTTLED)
        ft.throttle_wait_ms = 0  # no wait, so every pass reaches the ingress
        disp._network = ft
        path = self._write_pending_batch(disp)

        for _ in range(MAX_BATCH_ATTEMPTS * 3):
            disp._send_pending_batches()
        self.assertEqual(ft.send_calls, MAX_BATCH_ATTEMPTS * 3)
        self.assertNotEqual(self._first_event_id(path), KEvents.BATCH_DROPPED)
        self.assertEqual(disp._head_batch_attempts, 0)

    def test_throttled_holds_uploads_until_retry_after_has_passed(self):
        disp = _make_dispatcher(self._dir)
        disp.stop()
        ft = _FakeTransport(SendResult.THROTTLED)
        ft.throttle_wait_ms = 5_000
        disp._network = ft
        self._write_pending_batch(disp)

        self.assertFalse(disp._send_pending_batches())
        self.assertTrue(disp._send_pending_batches())  # still throttled: skipped, nothing sent
        self.assertEqual(ft.send_calls, 1)
        self.assertTrue(4_000 < disp._next_wait_millis(False) <= 5_000)  # sleeps until the throttle ends

        ft.result = SendResult.ACCEPTED
        later = time.monotonic() + 5.1
        with mock.patch.object(disp_mod.time, "monotonic", return_value=later):
            self.assertTrue(disp._send_pending_batches())
        self.assertEqual(ft.send_calls, 2)
        self.assertEqual(self._kwub_files(), [])

    def test_wait_for_a_throttle_ending_within_a_millisecond_is_one_millisecond(self):
        disp = _make_dispatcher(self._dir)
        disp.stop()
        disp._throttled_until = 100.0004
        with mock.patch.object(disp_mod.time, "monotonic", return_value=100.0):
            self.assertEqual(disp._next_wait_millis(False), 1)  # not the 30 s idle wait

    def test_throttle_ending_between_two_clock_reads_drains_instead_of_idling(self):
        disp = _make_dispatcher(self._dir)
        disp.stop()
        ft = _FakeTransport(SendResult.ACCEPTED)
        disp._network = ft
        self._write_pending_batch(disp)
        disp._throttled_until = 100.0

        with mock.patch.object(disp_mod.time, "monotonic", return_value=99.9999):
            progressing = disp._send_pending_batches()
        self.assertEqual(ft.send_calls, 0)
        with mock.patch.object(disp_mod.time, "monotonic", return_value=100.0):
            self.assertEqual(disp._next_wait_millis(progressing), 1)  # drain now, not the 30 s idle wait

    def test_long_throttle_still_wakes_on_the_idle_cadence(self):
        disp = _make_dispatcher(self._dir)
        disp.stop()
        disp._throttled_until = 100.0 + 360  # the longest throttle: 300 s plus 20 % jitter
        with mock.patch.object(disp_mod.time, "monotonic", return_value=100.0):
            self.assertEqual(disp._next_wait_millis(False), disp_mod._IDLE_WAIT_MS)

    def test_throttled_without_retry_after_holds_uploads_for_the_idle_wait(self):
        disp = _make_dispatcher(self._dir)
        disp.stop()
        ft = _FakeTransport(SendResult.THROTTLED)  # throttle_wait_ms None: no usable header
        disp._network = ft
        self._write_pending_batch(disp)

        disp._send_pending_batches()
        disp._send_pending_batches()
        self.assertEqual(ft.send_calls, 1)
        remaining_s = disp._throttled_until - time.monotonic()
        self.assertTrue(disp_mod._IDLE_WAIT_MS / 1000 - 1 < remaining_s <= disp_mod._IDLE_WAIT_MS / 1000)

    def test_failure_after_a_settled_batch_starts_the_new_heads_count_fresh(self):
        disp = _make_dispatcher(self._dir)
        disp.stop()
        ft = _FakeTransport(SendResult.ACCEPTED)
        results = iter([SendResult.ACCEPTED, SendResult.THROTTLED])
        ft.send_batch = lambda batch, test_user: next(results)
        disp._network = ft
        self._write_pending_batch(disp, num=0)
        head = disp._pending_batches[0]
        self._write_pending_batch(disp, num=1)
        disp._pending_batches.insert(0, head)
        disp._head_batch_attempts = 3  # refusals of the batch that is about to be accepted

        disp._send_pending_batches()
        self.assertEqual(len(disp._pending_batches), 1)
        self.assertEqual(disp._head_batch_attempts, 0)

    def test_throttled_ingress_receives_nothing_until_retry_after_then_every_batch_in_order(self):
        with MockIngress() as srv:
            srv.set_batch_status(429, retry_after="2")  # leaves room for the checks below on a slow runner
            disp = _make_dispatcher(self._dir, endpoint=srv.endpoint)
            try:
                disp.report_button_click("A")
                disp.send_now()
                self.assertTrue(wait_until(lambda: len(srv.batch_posts) == 1))
                for files in (2, 3):
                    disp.report_button_click("B")
                    disp.send_now()  # persists the event, but must not wake an upload during the throttle
                    self.assertTrue(wait_until(lambda: len(self._kwub_files()) == files))
                self.assertFalse(wait_until(lambda: len(srv.batch_posts) > 1, timeout=0.3))

                srv.set_batch_status(200)
                self.assertTrue(wait_until(lambda: not self._kwub_files(), timeout=5))
            finally:
                disp.stop()
        nums = [int(hdrs["k-batch"]) for hdrs, _ in srv.batch_posts[1:]]
        self.assertEqual(nums, [0, 1, 2])

    def test_consent_withdrawal_from_granted_purges_disk(self):
        with MockIngress() as srv:
            srv.set_batch_status(500)  # keep the batch on disk (rejected)
            disp = _make_dispatcher(self._dir, endpoint=srv.endpoint, consent=UserConsentState.GRANTED)
            try:
                disp.report_button_click("A")
                disp.send_now()
                self.assertTrue(wait_until(lambda: self._kwub_files()))  # persisted
                disp.set_user_consent(False)  # withdraw from GRANTED
                disp.send_now()
                self.assertTrue(wait_until(lambda: not self._kwub_files()))  # purged
            finally:
                disp.stop()

    def test_next_batch_num_seeded_past_leftover_files(self):
        # A leftover file from a previous process must not be overwritten by numbering from 0.
        # Use a valid batch so the send thread (dead endpoint -> unreachable) leaves it in place.
        leftover = KBatch(guid.from_uint64(1), guid.EMPTY, guid.EMPTY)
        leftover.batch_end_time = 100
        leftover.batch_num = 5
        leftover.data.write_string("payload")
        serializer.save_to_file(leftover, os.path.join(self._dir, "100_5.kwub"))

        disp = _make_dispatcher(self._dir)
        try:
            disp._load_pending_batches()  # idempotent; seeds past the leftover on first load
            self.assertEqual(disp._next_batch_num, 6)
        finally:
            disp.stop()

    def test_persist_now_writes_sub_threshold_events_synchronously(self):
        disp = _make_dispatcher(self._dir)
        try:
            disp.report_button_click("A")  # small event, below the send threshold
            self.assertEqual(self._kwub_files(), [])  # not persisted yet
            disp.persist_now()
            self.assertTrue(self._kwub_files())  # now on disk, synchronously
        finally:
            disp.stop()

    def test_periodic_flush_persists_without_explicit_send(self):
        original = disp_mod.FLUSH_INTERVAL_MS
        disp_mod.FLUSH_INTERVAL_MS = 150  # speed up the flush cadence for the test
        try:
            disp = _make_dispatcher(self._dir)
            try:
                disp.report_button_click("A")  # small; never call send_now/flush
                self.assertTrue(wait_until(lambda: self._kwub_files(), timeout=3.0))
            finally:
                disp.stop()
        finally:
            disp_mod.FLUSH_INTERVAL_MS = original

    def test_stop_persists_unflushed_tail(self):
        # stop() itself doesn't persist; the send thread's loop-exit final drain does. A small event
        # that never hit the send threshold must still be on disk once stop()/join returns.
        disp = _make_dispatcher(self._dir)  # dead endpoint -> nothing uploads/deletes
        disp.report_button_click("A")
        self.assertEqual(self._kwub_files(), [])  # below threshold, not yet persisted
        disp.stop()
        self.assertTrue(self._kwub_files())  # final drain on the way out saved it

    def test_drop_marker_carries_the_reason(self):
        disp = _make_dispatcher(self._dir)
        disp.stop()
        disp._network = _FakeTransport(SendResult.REJECTED)
        path = self._write_pending_batch(disp)
        for _ in range(MAX_BATCH_ATTEMPTS):
            disp._send_pending_batches()
        b = KBatch(guid.EMPTY, guid.EMPTY, guid.EMPTY)
        serializer.load_from_file(path, b)
        body = b.data.to_bytes()
        _ts, event_id = struct.unpack_from("<IH", body, 0)
        (reason,) = struct.unpack_from("<I", body, 6)
        self.assertEqual(event_id, KEvents.BATCH_DROPPED)
        self.assertEqual(reason, KBatchDropReason.TOO_MANY_UNSENT_EVENTS)

    def test_rejected_then_accepted_resets_attempts_and_clears_queue(self):
        disp = _make_dispatcher(self._dir)
        disp.stop()
        ft = _FakeTransport(SendResult.REJECTED)
        disp._network = ft
        self._write_pending_batch(disp)

        disp._send_pending_batches()  # one refusal
        self.assertEqual(disp._head_batch_attempts, 1)

        ft.result = SendResult.ACCEPTED
        disp._send_pending_batches()  # now it goes through
        self.assertEqual(disp._head_batch_attempts, 0)  # counter reset
        self.assertEqual(disp._pending_batches, [])  # queue drained
        self.assertEqual(self._kwub_files(), [])  # file deleted

    def test_persist_now_saves_tail_when_sender_is_stuck_in_upload(self):
        # The gap sdk.shutdown() closes: stop()'s join is bounded (2 s), but the send thread can be
        # parked in a ~30 s upload when we cancel, so its own loop-exit drain never runs before the
        # daemon thread is torn down. A synchronous persist_now() must still save the RAM tail.
        import threading

        entered = threading.Event()
        release = threading.Event()

        class _BlockingTransport:
            def send_batch(self, batch, test_user):
                entered.set()
                release.wait(5.0)  # park here, as a real upload stuck on the socket read would
                return SendResult.UNREACHABLE

            def close(self):
                pass

        disp = _make_dispatcher(self._dir)  # dead endpoint: sender idle until we feed it a batch
        disp._network = _BlockingTransport()
        try:
            # Give the sender a batch and wake it, so it parks inside the (blocking) upload.
            self._write_pending_batch(disp)
            disp.send_now()
            self.assertTrue(entered.wait(5.0))  # sender is now stuck in send_batch

            # A small tail event that only a final RAM->disk drain would persist.
            before = set(self._kwub_files())
            disp.report_button_click("TAIL")

            disp.stop()  # join times out; the stuck sender never runs its loop-exit drain
            self.assertGreater(disp._in_batch.data.length, 0)  # tail still stranded in RAM

            disp.persist_now()  # what shutdown() now does
            self.assertEqual(disp._in_batch.data.length, 0)  # tail moved out of RAM
            self.assertTrue(set(self._kwub_files()) - before)  # a new tail batch is on disk
        finally:
            release.set()
            disp.stop()


class DispatcherConsentTransitionTest(unittest.TestCase):
    """Direct coverage of the set_user_consent state machine (withdraw from any state)."""

    def setUp(self):
        self._dir = tempfile.mkdtemp()

    def _disp(self, consent):
        d = _make_dispatcher(self._dir, consent=consent)
        d.stop()  # we only inspect the pure state transition; no send loop needed
        return d

    def test_pending_grant_and_deny(self):
        self.assertEqual(self._disp(UserConsentState.PENDING).set_user_consent(True), UserConsentState.GRANTED)
        self.assertEqual(self._disp(UserConsentState.PENDING).set_user_consent(False), UserConsentState.DENIED)

    def test_withdraw_from_granted(self):
        self.assertEqual(self._disp(UserConsentState.GRANTED).set_user_consent(False), UserConsentState.DENIED)

    def test_grant_when_not_required_stays_not_required(self):
        self.assertEqual(
            self._disp(UserConsentState.NOT_REQUIRED).set_user_consent(True), UserConsentState.NOT_REQUIRED
        )

    def test_deny_from_not_required_becomes_denied(self):
        self.assertEqual(self._disp(UserConsentState.NOT_REQUIRED).set_user_consent(False), UserConsentState.DENIED)

    def test_regrant_after_deny(self):
        d = self._disp(UserConsentState.PENDING)
        self.assertEqual(d.set_user_consent(False), UserConsentState.DENIED)
        self.assertEqual(d.set_user_consent(True), UserConsentState.GRANTED)  # not stuck at Denied


OLD_INSTALL = guid.from_uint64(11)  # what _make_dispatcher starts with
USER = guid.from_uint64(7)
_CONFIG = KeewanoConfig(api_key="tok", app_version="1.0.0")


class DispatcherIdentityTest(unittest.TestCase):
    """reset_state's engine: every batch uploads under the identity it was collected with, including the
    ones still on disk across an offline stretch, a process death mid-reset and a restart."""

    def setUp(self):
        self._base = tempfile.mkdtemp()
        self._dir = os.path.join(self._base, "batches")
        self._store = KStorage(self._base)
        self._started = []

    def tearDown(self):
        for d in self._started:
            d.stop()

    def _start(self, ids, endpoint=None):
        """A dispatcher on this folder (offline unless ``endpoint`` is live), as initialize builds one."""
        d = _make_dispatcher(
            self._dir,
            endpoint=endpoint or "http://127.0.0.1:1/base",
            install_id=ids.install_id,
            data_session_id=guid.new_guid(),
        )
        if endpoint is None:
            # Refused at once: a real dead port can outlast stop()'s join on Windows.
            d._network = _FakeTransport(SendResult.UNREACHABLE)
        if ids.entity_id != guid.EMPTY:
            d.assign_entity_id(ids.entity_id)
        self._started.append(d)
        return d

    def _reset(self, d, ids):
        """Runs reset_state's body on this folder; returns the new ids."""
        return sdkmod._reset_identity(d, ids, self._store, _CONFIG)

    def _kwub_files(self):
        return sorted(f for f in os.listdir(self._dir) if f.endswith(".kwub"))

    def _relaunch_and_upload(self, expected_posts):
        """A fresh process on the same folder, as initialize runs it, uploading everything. Returns the
        uploads' headers and bodies in upload order, which ties between batches a reset numbers alike."""
        ids = self._store.load_or_init_identifiers()
        with MockIngress() as srv:
            d = self._start(ids, endpoint=srv.endpoint)
            d.send_now()
            self.assertTrue(wait_until(lambda: len(srv.batch_posts) >= expected_posts))
            self.assertTrue(wait_until(lambda: not self._kwub_files()))
            d.stop()
        return srv.batch_posts

    def _ids(self, entity_id=guid.EMPTY):
        ids = EntityIdentifiers(OLD_INSTALL, entity_id)
        self.assertTrue(self._store.save_identifiers(ids))
        return ids

    def test_events_before_a_reset_upload_under_the_old_identity_and_after_it_under_the_new(self):
        old_ids = self._ids(USER)
        d = self._start(old_ids)
        d.report_button_click("before")
        new_ids = self._reset(d, old_ids)
        d.report_button_click("after")
        d.stop()

        posts = self._relaunch_and_upload(2)
        old_hdrs, old_body = next(post for post in posts if b"before" in post[1])
        new_hdrs, new_body = next(post for post in posts if b"after" in post[1])
        self.assertEqual((old_hdrs["k-installid"], old_hdrs["k-uid"]), (str(OLD_INSTALL), str(USER)))
        self.assertIn(b"before", old_body)
        self.assertNotIn(b"after", old_body)
        self.assertEqual((new_hdrs["k-installid"], new_hdrs["k-uid"]), (str(new_ids.install_id), str(guid.EMPTY)))
        self.assertIn(b"after", new_body)
        self.assertNotEqual(old_hdrs["k-ds"], new_hdrs["k-ds"])

    def test_batch_numbering_restarts_without_overwriting_the_old_batches(self):
        old_ids = self._ids()
        d = self._start(old_ids)
        d.report_button_click("before")
        new_ids = self._reset(d, old_ids)
        d.report_button_click("after")
        d.stop()

        self.assertEqual(self._store.load_or_init_identifiers().install_id, new_ids.install_id)
        names = self._kwub_files()
        for install_id in (OLD_INSTALL, new_ids.install_id):
            self.assertTrue(any(name.endswith(f"_0_{install_id.to_bytes().hex()}.kwub") for name in names))

    def test_two_offline_resets_upload_each_batch_under_its_own_install_id(self):
        ids_a = self._ids()
        d = self._start(ids_a)
        d.report_button_click("click-a")
        ids_b = self._reset(d, ids_a)
        d.report_button_click("click-b")
        ids_c = self._reset(d, ids_b)
        d.report_button_click("click-c")
        d.stop()

        posts = self._relaunch_and_upload(3)
        expected = {b"click-a": OLD_INSTALL, b"click-b": ids_b.install_id, b"click-c": ids_c.install_id}
        for label, install_id in expected.items():
            self.assertEqual({h["k-installid"] for h, body in posts if label in body}, {str(install_id)})

    def test_events_reported_during_the_reset_are_dropped(self):
        old_ids = self._ids()
        d = self._start(old_ids)
        new_ids = EntityIdentifiers(guid.new_guid(), guid.EMPTY)
        d.persist_now()
        d.report_button_click("late")  # a caller still using the dispatcher while the reset runs
        d.switch_identity(new_ids.install_id, guid.new_guid())
        d.stop()
        self.assertTrue(self._store.save_identifiers(new_ids))

        self.assertEqual(self._relaunch_and_upload(0), [])

    def test_a_process_death_right_after_the_new_ids_are_saved_keeps_the_old_batches_old(self):
        old_ids = self._ids(USER)
        d = self._start(old_ids)
        d.report_button_click("before")
        d.stop()
        self.assertTrue(self._store.save_identifiers(EntityIdentifiers(guid.new_guid(), guid.EMPTY)))
        # The process dies here, before the dispatcher switches.

        posts = self._relaunch_and_upload(1)
        self.assertEqual([(h["k-installid"], h["k-uid"]) for h, _ in posts], [(str(OLD_INSTALL), str(USER))])

    def test_the_tester_flag_outlives_a_reset(self):
        # The marker tags a QA device, not a user: QA traffic after a logout must stay out of production.
        old_ids = self._ids()
        d = self._start(old_ids)
        d.set_test_user_name("qa-bob")  # not on disk yet: the send thread writes it
        d.report_button_click("before")
        self._reset(d, old_ids)
        d.report_button_click("after")
        d.stop()

        posts = self._relaunch_and_upload(2)
        self.assertEqual({h.get("k-tester") for h, _ in posts}, {"qa-bob"})

    def test_a_failed_save_changes_nothing(self):
        old_ids = self._ids()
        d = self._start(old_ids)
        d.report_button_click("before")
        with mock.patch.object(self._store, "save_identifiers", return_value=False):
            with self.assertLogs("keewano_sdk", level="ERROR"):
                self.assertIs(self._reset(d, old_ids), old_ids)
        self.assertEqual((d._install_id, d._in_batch.install_id), (OLD_INSTALL, OLD_INSTALL))
        self.assertEqual(self._store.load_or_init_identifiers().install_id, OLD_INSTALL)

    def test_sending_resumes_under_the_new_identity(self):
        old_ids = self._ids()
        with MockIngress() as srv:
            d = self._start(old_ids, endpoint=srv.endpoint)
            new_ids = self._reset(d, old_ids)
            d.report_button_click("after")
            d.persist_now()
            self.assertTrue(wait_until(lambda: any(b"after" in body for _, body in srv.batch_posts)))
            d.stop()
        (hdrs,) = [h for h, body in srv.batch_posts if b"after" in body]
        self.assertEqual(hdrs["k-installid"], str(new_ids.install_id))

    def test_a_reset_does_not_wait_for_an_upload_in_flight(self):
        entered, release, finished = threading.Event(), threading.Event(), threading.Event()

        class _BlockingTransport(_FakeTransport):
            def send_batch(self, batch, test_user):
                entered.set()
                release.wait(5.0)
                finished.set()
                return SendResult.ACCEPTED

        old_ids = self._ids()
        d = self._start(old_ids)
        d._network = _BlockingTransport(SendResult.ACCEPTED)
        d.report_button_click("before")
        d.persist_now()
        d.send_now()
        self.assertTrue(entered.wait(5.0))
        try:
            new_ids = self._reset(d, old_ids)
            self.assertFalse(finished.is_set())
        finally:
            release.set()
        self.assertEqual(self._store.load_or_init_identifiers().install_id, new_ids.install_id)


if __name__ == "__main__":
    unittest.main()
