# """Offline tests for Trade_Monitor private WebSocket event handling.

# These tests stub the Delta REST client and credentials before importing the
# monitor. They never open a WebSocket or send requests/orders to Delta.
# """

# import importlib.util
# import json
# import sys
# import types
# import unittest
# from pathlib import Path
# from unittest.mock import patch

# MONITOR_PATH = Path(__file__).resolve().parent.parent / "Trade_Monitor_v2.py"


# def load_monitor_module():
#     # Prevent the monitor import from constructing a real exchange client or
#     # reading real API credentials. The monitor's event handlers need neither.
#     fake_client_module = types.ModuleType("client")

#     class FakeDeltaClient:
#         def request(self, *args, **kwargs):
#             raise AssertionError("REST request attempted during offline unit test")

#     fake_client_module.DeltaClient = FakeDeltaClient

#     fake_config_module = types.ModuleType("config")
#     fake_config_module.settings = types.SimpleNamespace(
#         DELTA_API_KEY="OFFLINE_TEST_KEY",
#         DELTA_API_SECRET="OFFLINE_TEST_SECRET",
#     )

#     module_name = "trade_monitor_under_test"
#     spec = importlib.util.spec_from_file_location(module_name, MONITOR_PATH)
#     module = importlib.util.module_from_spec(spec)

#     with patch.dict(sys.modules, {
#         "client": fake_client_module,
#         "config": fake_config_module,
#     }):
#         spec.loader.exec_module(module)

#     return module


# class PrivateAccountFeedEventTests(unittest.TestCase):
#     @classmethod
#     def setUpClass(cls):
#         cls.monitor = load_monitor_module()

#     def setUp(self):
#         self.feed = self.monitor.PrivateAccountFeed(
#             symbol="P-BTC-TEST",
#             product_id=12345,
#             tracked_order_ids={1001, 1002, 1003},
#         )

#     def send(self, message):
#         self.feed.on_message(None, json.dumps(message))

#     def test_order_snapshot_loads_only_tracked_orders(self):
#         self.send({
#             "type": "orders",
#             "symbol": "P-BTC-TEST",
#             "action": "snapshot",
#             "meta": {"seq_no": 10},
#             "result": [
#                 {"id": 1001, "state": "closed", "side": "buy"},
#                 {"id": 1002, "state": "pending", "side": "sell"},
#                 {"id": 9999, "state": "open", "side": "buy"},
#             ],
#         })

#         snapshot = self.feed.snapshot()
#         self.assertEqual(set(snapshot["orders"]), {1001, 1002})
#         self.assertEqual(snapshot["orders"][1001]["state"], "closed")
#         self.assertEqual(snapshot["orders"][1002]["state"], "pending")
#         self.assertEqual(self.feed.order_seq_no, 10)
#         self.assertFalse(snapshot["sequence_gap"])

#     def test_incremental_order_event_updates_existing_order(self):
#         self.send({
#             "type": "orders", "symbol": "P-BTC-TEST",
#             "action": "snapshot", "meta": {"seq_no": 20},
#             "result": [{"id": 1002, "state": "pending", "unfilled_size": 1}],
#         })
#         self.send({
#             "type": "orders", "symbol": "P-BTC-TEST",
#             "action": "update", "seq_no": 21,
#             "id": 1002, "state": "closed", "unfilled_size": 0,
#         })

#         order = self.feed.snapshot()["orders"][1002]
#         self.assertEqual(order["state"], "closed")
#         self.assertEqual(order["unfilled_size"], 0)
#         self.assertEqual(self.feed.order_seq_no, 21)
#         self.assertFalse(self.feed.sequence_gap)

#     def test_untracked_incremental_order_is_ignored(self):
#         self.send({
#             "type": "orders", "symbol": "P-BTC-TEST",
#             "action": "update", "seq_no": 1,
#             "id": 7777, "state": "closed",
#         })
#         self.assertEqual(self.feed.snapshot()["orders"], {})

#     def test_order_sequence_gap_is_flagged(self):
#         self.send({
#             "type": "orders", "symbol": "P-BTC-TEST",
#             "action": "snapshot", "meta": {"seq_no": 30},
#             "result": [],
#         })
#         self.send({
#             "type": "orders", "symbol": "P-BTC-TEST",
#             "action": "update", "seq_no": 32,
#             "id": 1001, "state": "pending",
#         })
#         self.assertTrue(self.feed.snapshot()["sequence_gap"])
#         self.assertIn("expected 31, got 32", self.feed.snapshot()["last_error"])

#     def test_position_snapshot_and_incremental_update(self):
#         self.send({
#             "type": "positions", "action": "snapshot",
#             "result": [
#                 {"symbol": "OTHER", "product_id": 999, "size": 8},
#                 {"symbol": "P-BTC-TEST", "product_id": 12345, "size": 1},
#             ],
#         })
#         self.assertEqual(self.feed.snapshot()["position"]["size"], 1)
#         self.assertTrue(self.feed.snapshot()["position_snapshot_received"])

#         self.send({
#             "type": "positions", "action": "update",
#             "symbol": "P-BTC-TEST", "product_id": 12345,
#             "size": 2, "entry_price": "850",
#         })
#         position = self.feed.snapshot()["position"]
#         self.assertEqual(position["size"], 2)
#         self.assertEqual(position["entry_price"], "850")

#     def test_position_delete_sets_position_size_to_zero(self):
#         self.send({
#             "type": "positions", "action": "update",
#             "symbol": "P-BTC-TEST", "product_id": 12345, "size": 1,
#         })
#         self.send({
#             "type": "positions", "action": "delete",
#             "symbol": "P-BTC-TEST", "product_id": 12345,
#         })
#         position = self.feed.snapshot()["position"]
#         self.assertEqual(position["size"], 0)
#         self.assertEqual(position["symbol"], "P-BTC-TEST")

#     def test_other_symbol_position_event_is_ignored(self):
#         self.send({
#             "type": "positions", "action": "update",
#             "symbol": "OTHER", "product_id": 999,
#             "size": 9,
#         })
#         self.assertEqual(self.feed.snapshot()["position"]["size"], 0)


# if __name__ == "__main__":
#     unittest.main(verbosity=2)






"""Offline tests for Trade_Monitor private WebSocket event handling.

These tests stub the Delta REST client and credentials before importing the
monitor. They never open a WebSocket or send requests/orders to Delta.
"""

import importlib.util
import json
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import patch

MONITOR_PATH = Path(__file__).resolve().parent.parent / "Trade_Monitor_v2.py"


def load_monitor_module():
    # Prevent the monitor import from constructing a real exchange client or
    # reading real API credentials. The monitor's event handlers need neither.
    fake_client_module = types.ModuleType("client")

    class FakeDeltaClient:
        def request(self, *args, **kwargs):
            raise AssertionError("REST request attempted during offline unit test")

    fake_client_module.DeltaClient = FakeDeltaClient

    fake_config_module = types.ModuleType("config")
    fake_config_module.settings = types.SimpleNamespace(
        DELTA_API_KEY="OFFLINE_TEST_KEY",
        DELTA_API_SECRET="OFFLINE_TEST_SECRET",
    )

    module_name = "trade_monitor_under_test"
    spec = importlib.util.spec_from_file_location(module_name, MONITOR_PATH)
    module = importlib.util.module_from_spec(spec)

    with patch.dict(sys.modules, {
        "client": fake_client_module,
        "config": fake_config_module,
    }):
        spec.loader.exec_module(module)

    return module


class PrivateAccountFeedEventTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.monitor = load_monitor_module()

    def setUp(self):
        self.feed = self.monitor.PrivateAccountFeed(
            symbol="P-BTC-TEST",
            product_id=12345,
            tracked_order_ids={1001, 1002, 1003},
        )

    def send(self, message):
        self.feed.on_message(None, json.dumps(message))

    def test_order_snapshot_loads_only_tracked_orders(self):
        self.send({
            "type": "orders",
            "symbol": "P-BTC-TEST",
            "action": "snapshot",
            "meta": {"seq_no": 10},
            "result": [
                {"id": 1001, "state": "closed", "side": "buy"},
                {"id": 1002, "state": "pending", "side": "sell"},
                {"id": 9999, "state": "open", "side": "buy"},
            ],
        })

        snapshot = self.feed.snapshot()
        self.assertEqual(set(snapshot["orders"]), {1001, 1002})
        self.assertEqual(snapshot["orders"][1001]["state"], "closed")
        self.assertEqual(snapshot["orders"][1002]["state"], "pending")
        self.assertEqual(self.feed.order_seq_no, 10)
        self.assertFalse(snapshot["sequence_gap"])

    def test_incremental_order_event_updates_existing_order(self):
        self.send({
            "type": "orders", "symbol": "P-BTC-TEST",
            "action": "snapshot", "meta": {"seq_no": 20},
            "result": [{"id": 1002, "state": "pending", "unfilled_size": 1}],
        })
        self.send({
            "type": "orders", "symbol": "P-BTC-TEST",
            "action": "update", "seq_no": 21,
            "id": 1002, "state": "closed", "unfilled_size": 0,
        })

        order = self.feed.snapshot()["orders"][1002]
        self.assertEqual(order["state"], "closed")
        self.assertEqual(order["unfilled_size"], 0)
        self.assertEqual(self.feed.order_seq_no, 21)
        self.assertFalse(self.feed.sequence_gap)

    def test_untracked_incremental_order_is_ignored(self):
        self.send({
            "type": "orders", "symbol": "P-BTC-TEST",
            "action": "update", "seq_no": 1,
            "id": 7777, "state": "closed",
        })
        self.assertEqual(self.feed.snapshot()["orders"], {})

    def test_order_sequence_gap_is_flagged(self):
        self.send({
            "type": "orders", "symbol": "P-BTC-TEST",
            "action": "snapshot", "meta": {"seq_no": 30},
            "result": [],
        })
        self.send({
            "type": "orders", "symbol": "P-BTC-TEST",
            "action": "update", "seq_no": 32,
            "id": 1001, "state": "pending",
        })
        self.assertTrue(self.feed.snapshot()["sequence_gap"])
        self.assertIn("expected 31, got 32", self.feed.snapshot()["last_error"])

    def test_position_snapshot_and_incremental_update(self):
        self.send({
            "type": "positions", "action": "snapshot",
            "result": [
                {"symbol": "OTHER", "product_id": 999, "size": 8},
                {"symbol": "P-BTC-TEST", "product_id": 12345, "size": 1},
            ],
        })
        self.assertEqual(self.feed.snapshot()["position"]["size"], 1)
        self.assertTrue(self.feed.snapshot()["position_snapshot_received"])

        self.send({
            "type": "positions", "action": "update",
            "symbol": "P-BTC-TEST", "product_id": 12345,
            "size": 2, "entry_price": "850",
        })
        position = self.feed.snapshot()["position"]
        self.assertEqual(position["size"], 2)
        self.assertEqual(position["entry_price"], "850")

    def test_position_delete_sets_position_size_to_zero(self):
        self.send({
            "type": "positions", "action": "update",
            "symbol": "P-BTC-TEST", "product_id": 12345, "size": 1,
        })
        self.send({
            "type": "positions", "action": "delete",
            "symbol": "P-BTC-TEST", "product_id": 12345,
        })
        position = self.feed.snapshot()["position"]
        self.assertEqual(position["size"], 0)
        self.assertEqual(position["symbol"], "P-BTC-TEST")

    def test_other_symbol_position_event_is_ignored(self):
        self.send({
            "type": "positions", "action": "update",
            "symbol": "OTHER", "product_id": 999,
            "size": 9,
        })
        self.assertEqual(self.feed.snapshot()["position"]["size"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)