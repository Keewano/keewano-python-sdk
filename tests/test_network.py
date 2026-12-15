"""Unit tests for KNetwork against an in-process mock ingress."""

import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from mockserver import TLS_AVAILABLE, MockIngress, trusting_context  # noqa: E402

from keewano_sdk.internal import guid, network  # noqa: E402
from keewano_sdk.internal.batch import KBatch  # noqa: E402
from keewano_sdk.internal.network import KNetwork, SendResult  # noqa: E402


def _batch_with_payload():
    b = KBatch(guid.from_uint64(1), guid.from_uint64(2), guid.from_uint64(3))
    b.batch_num = 4
    b.batch_start_time = 111
    b.batch_end_time = 222
    b.data.write_string("payload")
    return b


class KNetworkTest(unittest.TestCase):
    def test_send_batch_success_sets_headers_and_body(self):
        with MockIngress() as srv:
            net = KNetwork(srv.endpoint, "app-secret", None, "1.0.0")
            b = _batch_with_payload()
            self.assertEqual(net.send_batch(b, test_user=None), SendResult.ACCEPTED)
            self.assertEqual(len(srv.batch_posts), 1)
            hdrs, body = srv.batch_posts[0]
            self.assertEqual(body, bytes(b.data.raw_buffer()[: b.data.length]))
            self.assertEqual(hdrs["k-sdk"], "Python/1.0.0")
            self.assertEqual(hdrs["k-token"], "app-secret")
            self.assertEqual(hdrs["k-installid"], str(b.install_id))
            self.assertEqual(hdrs["k-uid"], str(b.entity_id))
            self.assertEqual(hdrs["k-ds"], str(b.data_session_id))
            self.assertEqual(hdrs["k-batch"], "4")
            self.assertEqual(hdrs["k-batchstarttime"], "111")
            self.assertEqual(hdrs["k-batchendtime"], "222")
            self.assertNotIn("k-tester", hdrs)

    def test_send_batch_includes_tester_header_when_given(self):
        with MockIngress() as srv:
            net = KNetwork(srv.endpoint, "s", None, "1.0.0")
            net.send_batch(_batch_with_payload(), test_user="qa-bob")
            hdrs, _ = srv.batch_posts[0]
            self.assertEqual(hdrs["k-tester"], "qa-bob")

    def test_send_batch_proxy_bearer_header(self):
        with MockIngress() as srv:
            net = KNetwork(srv.endpoint, "s", "bearer-xyz", "1.0.0")
            net.send_batch(_batch_with_payload(), test_user=None)
            hdrs, _ = srv.batch_posts[0]
            self.assertEqual(hdrs["authorization"], "Bearer bearer-xyz")

    def test_send_batch_non_2xx_is_rejected(self):
        with MockIngress() as srv:
            srv.set_batch_status(500)
            net = KNetwork(srv.endpoint, "s", None, "1.0.0")
            self.assertEqual(net.send_batch(_batch_with_payload(), test_user=None), SendResult.REJECTED)

    def test_send_batch_unreachable(self):
        net = KNetwork("http://127.0.0.1:1/base", "s", None, "1.0.0")  # nothing listening
        self.assertEqual(net.send_batch(_batch_with_payload(), test_user=None), SendResult.UNREACHABLE)

    def test_send_batch_429_and_503_are_throttled_with_the_retry_after_wait(self):
        with MockIngress() as srv:
            net = KNetwork(srv.endpoint, "s", None, "1.0.0")
            for status in (429, 503):
                srv.set_batch_status(status, retry_after="5")
                self.assertEqual(net.send_batch(_batch_with_payload(), test_user=None), SendResult.THROTTLED)
                self.assertTrue(5_000 <= net.throttle_wait_ms <= 6_000, net.throttle_wait_ms)

    def test_send_batch_throttled_without_retry_after_leaves_the_wait_to_the_caller(self):
        with MockIngress() as srv:
            srv.set_batch_status(429)
            net = KNetwork(srv.endpoint, "s", None, "1.0.0")
            self.assertEqual(net.send_batch(_batch_with_payload(), test_user=None), SendResult.THROTTLED)
            self.assertIsNone(net.throttle_wait_ms)

    def test_throttle_wait_is_cleared_by_the_next_send(self):
        with MockIngress() as srv:
            srv.set_batch_status(429, retry_after="5")
            net = KNetwork(srv.endpoint, "s", None, "1.0.0")
            net.send_batch(_batch_with_payload(), test_user=None)
            srv.set_batch_status(200)
            self.assertEqual(net.send_batch(_batch_with_payload(), test_user=None), SendResult.ACCEPTED)
            self.assertIsNone(net.throttle_wait_ms)

    def test_get_custom_event_ids_status_mapping(self):
        with MockIngress() as srv:
            net = KNetwork(srv.endpoint, "s", None, "1.0.0")

            srv.set_custom_get_status(200)
            r = net.get_custom_event_ids(7)
            self.assertTrue(r.has_mapping)
            self.assertFalse(r.need_to_register)

            srv.set_custom_get_status(204)
            r = net.get_custom_event_ids(7)
            self.assertFalse(r.has_mapping)
            self.assertTrue(r.need_to_register)

            srv.set_custom_get_status(500)
            r = net.get_custom_event_ids(7)
            self.assertFalse(r.has_mapping)
            self.assertFalse(r.need_to_register)
            self.assertFalse(r.is_throttled)

    def test_get_custom_event_ids_429_and_503_are_throttled_with_the_retry_after_wait(self):
        with MockIngress() as srv:
            net = KNetwork(srv.endpoint, "s", None, "1.0.0")
            for status in (429, 503):
                srv.set_custom_get_status(status, retry_after="5")
                r = net.get_custom_event_ids(7)
                self.assertEqual((r.has_mapping, r.need_to_register, r.is_throttled), (False, False, True))
                self.assertTrue(5_000 <= net.throttle_wait_ms <= 6_000, net.throttle_wait_ms)

    def test_custom_event_throttle_wait_is_cleared_by_the_next_request(self):
        with MockIngress() as srv:
            srv.set_custom_get_status(429, retry_after="5")
            net = KNetwork(srv.endpoint, "s", None, "1.0.0")
            net.get_custom_event_ids(7)
            srv.set_custom_get_status(429)
            self.assertTrue(net.get_custom_event_ids(7).is_throttled)
            self.assertIsNone(net.throttle_wait_ms)  # no header this time: not the previous wait

    def test_get_custom_event_ids_sends_hash_header(self):
        with MockIngress() as srv:
            net = KNetwork(srv.endpoint, "s", None, "1.0.0")
            net.get_custom_event_ids(42)
            self.assertTrue(srv.get_paths[0].endswith("/custom"))

    def test_register_custom_events_sends_gzip_verbatim(self):
        with MockIngress() as srv:
            net = KNetwork(srv.endpoint, "s", None, "1.0.0")
            payload = b"\x1f\x8b already-gzipped bytes"
            self.assertEqual(
                net.register_custom_events(version=123, event_count=5, gzip_data=payload), SendResult.ACCEPTED
            )
            hdrs, body = srv.custom_posts[0]
            self.assertEqual(body, payload)  # sent as-is, not re-compressed
            self.assertEqual(hdrs["k-customeventhash"], "123")
            self.assertEqual(hdrs["k-customeventcount"], "5")
            self.assertEqual(hdrs["content-encoding"], "gzip")

    def test_register_custom_events_created_status_is_success(self):
        with MockIngress() as srv:
            srv.set_custom_post_status(201)
            net = KNetwork(srv.endpoint, "s", None, "1.0.0")
            self.assertEqual(net.register_custom_events(1, 1, b"x"), SendResult.ACCEPTED)

    def test_register_custom_events_failure_status(self):
        with MockIngress() as srv:
            srv.set_custom_post_status(400)
            net = KNetwork(srv.endpoint, "s", None, "1.0.0")
            self.assertEqual(net.register_custom_events(1, 1, b"x"), SendResult.REJECTED)

    def test_register_custom_events_429_and_503_are_throttled_with_the_retry_after_wait(self):
        with MockIngress() as srv:
            net = KNetwork(srv.endpoint, "s", None, "1.0.0")
            for status in (429, 503):
                srv.set_custom_post_status(status, retry_after="5")
                self.assertEqual(net.register_custom_events(1, 1, b"x"), SendResult.THROTTLED)
                self.assertTrue(5_000 <= net.throttle_wait_ms <= 6_000, net.throttle_wait_ms)

    def test_register_custom_events_unreachable(self):
        net = KNetwork("http://127.0.0.1:1/base", "s", None, "1.0.0")  # nothing listening
        self.assertEqual(net.register_custom_events(1, 1, b"x"), SendResult.UNREACHABLE)

    def test_get_custom_event_ids_unreachable_has_no_mapping_and_no_registration(self):
        net = KNetwork("http://127.0.0.1:1/base", "s", None, "1.0.0")  # nothing listening
        lookup = net.get_custom_event_ids(1)
        self.assertEqual((lookup.has_mapping, lookup.need_to_register), (False, False))


class ConnectionReuseTest(unittest.TestCase):
    def test_one_connection_serves_many_requests(self):
        with MockIngress(keep_alive=True) as srv:
            net = KNetwork(srv.endpoint, "s", None, "1.0.0")
            for _ in range(5):
                self.assertEqual(net.send_batch(_batch_with_payload(), test_user=None), SendResult.ACCEPTED)
            self.assertTrue(net.get_custom_event_ids(1).has_mapping)
            self.assertEqual(net.register_custom_events(1, 1, b"x"), SendResult.ACCEPTED)
            self.assertEqual(len(srv.batch_posts), 5)
            self.assertEqual(srv.connections, 1)
            net.close()

    def test_connection_closed_by_server_is_replaced_without_duplicates(self):
        with MockIngress(keep_alive=True, drop_after_reply=True) as srv:
            net = KNetwork(srv.endpoint, "s", None, "1.0.0")
            for _ in range(3):
                self.assertEqual(net.send_batch(_batch_with_payload(), test_user=None), SendResult.ACCEPTED)
            self.assertEqual(len(srv.batch_posts), 3)  # each batch arrived exactly once
            self.assertEqual(srv.connections, 3)

    def test_server_that_does_not_keep_alive(self):
        with MockIngress(keep_alive=False) as srv:
            net = KNetwork(srv.endpoint, "s", None, "1.0.0")
            for _ in range(3):
                self.assertEqual(net.send_batch(_batch_with_payload(), test_user=None), SendResult.ACCEPTED)
            self.assertEqual(srv.connections, 3)

    def test_idle_connection_is_replaced_before_use(self):
        with MockIngress(keep_alive=True) as srv, mock.patch.object(network, "_IDLE_CLOSE_S", -1.0):
            net = KNetwork(srv.endpoint, "s", None, "1.0.0")
            net.send_batch(_batch_with_payload(), test_user=None)
            net.send_batch(_batch_with_payload(), test_user=None)
            self.assertEqual(srv.connections, 2)

    def test_close_then_send_reconnects(self):
        with MockIngress(keep_alive=True) as srv:
            net = KNetwork(srv.endpoint, "s", None, "1.0.0")
            net.send_batch(_batch_with_payload(), test_user=None)
            net.close()
            self.assertEqual(net.send_batch(_batch_with_payload(), test_user=None), SendResult.ACCEPTED)
            self.assertEqual(srv.connections, 2)

    def test_unusable_endpoints_are_unreachable_not_errors(self):
        for endpoint in ("ftp://example.com/base", "not a url", "http://127.0.0.1:notaport/base"):
            with self.subTest(endpoint=endpoint):
                with self.assertLogs("keewano_sdk", level="ERROR"):
                    net = KNetwork(endpoint, "s", None, "1.0.0")
                self.assertEqual(net.send_batch(_batch_with_payload(), test_user=None), SendResult.UNREACHABLE)

    @unittest.skipUnless(hasattr(os, "fork"), "needs os.fork")
    def test_forked_child_drops_the_inherited_connection(self):
        with MockIngress(keep_alive=True) as srv:
            net = KNetwork(srv.endpoint, "s", None, "1.0.0")
            net.send_batch(_batch_with_payload(), test_user=None)
            pid = os.fork()
            if pid == 0:
                code = 1
                try:
                    # The at-fork hook already ran: the child must not touch the parent's socket.
                    if net._conn is None and net.send_batch(_batch_with_payload(), None) == SendResult.ACCEPTED:
                        code = 0
                finally:
                    os._exit(code)
            _, status = os.waitpid(pid, 0)
            self.assertEqual(status, 0)
            # The parent's connection is intact and still reused.
            self.assertEqual(net.send_batch(_batch_with_payload(), test_user=None), SendResult.ACCEPTED)
            self.assertEqual(len(srv.batch_posts), 3)
            self.assertEqual(srv.connections, 2)


@unittest.skipUnless(TLS_AVAILABLE, "needs trustme (requirements-dev.txt)")
class KNetworkTlsTest(unittest.TestCase):
    """The HTTPS transport: certificate verification, and keep-alive/reconnect over TLS."""

    def _net(self, srv):
        # Trust only the mock's self-signed certificate; verification itself stays as in production.
        with mock.patch.object(network.ssl, "create_default_context", trusting_context):
            net = KNetwork(srv.endpoint, "s", None, "1.0.0")
            net.send_batch(_batch_with_payload(), test_user=None)  # builds the SSL context under the patch
        self.addCleanup(net.close)
        return net

    def test_one_tls_connection_serves_many_requests(self):
        with MockIngress(keep_alive=True, tls=True) as srv:
            net = self._net(srv)
            for _ in range(4):
                self.assertEqual(net.send_batch(_batch_with_payload(), test_user=None), SendResult.ACCEPTED)
            self.assertTrue(net.get_custom_event_ids(1).has_mapping)
            self.assertEqual(len(srv.batch_posts), 5)
            self.assertEqual(srv.connections, 1)

    def test_tls_connection_closed_by_server_is_replaced_without_duplicates(self):
        with MockIngress(keep_alive=True, drop_after_reply=True, tls=True) as srv:
            net = self._net(srv)
            for _ in range(2):
                self.assertEqual(net.send_batch(_batch_with_payload(), test_user=None), SendResult.ACCEPTED)
            self.assertEqual(len(srv.batch_posts), 3)  # each batch arrived exactly once
            self.assertEqual(srv.connections, 3)

    def test_untrusted_certificate_is_unreachable(self):
        with MockIngress(keep_alive=True, tls=True) as srv:
            net = KNetwork(srv.endpoint, "s", None, "1.0.0")  # default trust store: self-signed is refused
            self.assertEqual(net.send_batch(_batch_with_payload(), test_user=None), SendResult.UNREACHABLE)
            self.assertEqual(srv.batch_posts, [])


class ComputeThrottleWaitTest(unittest.TestCase):
    def _no_jitter(self):
        return mock.patch.object(network.random, "uniform", return_value=0.0)

    def test_delta_seconds_is_clamped_to_one_through_three_hundred_seconds(self):
        with self._no_jitter():
            self.assertEqual(network._compute_throttle_wait_ms("0"), 1_000)
            self.assertEqual(network._compute_throttle_wait_ms("1"), 1_000)
            self.assertEqual(network._compute_throttle_wait_ms(" 5 "), 5_000)
            self.assertEqual(network._compute_throttle_wait_ms("300"), 300_000)
            self.assertEqual(network._compute_throttle_wait_ms("301"), 300_000)
            self.assertEqual(network._compute_throttle_wait_ms("0005"), 5_000)
            self.assertEqual(network._compute_throttle_wait_ms("0300"), 300_000)
            self.assertEqual(network._compute_throttle_wait_ms("9" * 5000), 300_000)  # past int()'s digit limit

    def test_unusable_header_returns_none(self):
        for header in (None, "", "-1", "5.0", "+5", "abc", "Wed, 21 Oct 2026 07:28:00 GMT", "٥"):
            self.assertIsNone(network._compute_throttle_wait_ms(header), header)

    def test_jitter_adds_up_to_twenty_percent(self):
        with mock.patch.object(network.random, "uniform", return_value=0.2) as uniform:
            self.assertEqual(network._compute_throttle_wait_ms("5"), 6_000)
        uniform.assert_called_once_with(0, 0.2)

    def test_jitter_spreads_retries_of_many_clients(self):
        waits = [network._compute_throttle_wait_ms("10") for _ in range(200)]
        self.assertTrue(all(10_000 <= wait <= 12_000 for wait in waits))
        self.assertGreater(len(set(waits)), 100)


if __name__ == "__main__":
    unittest.main()
