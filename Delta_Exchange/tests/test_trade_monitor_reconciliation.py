"""Offline regression tests for per-entity REST/WebSocket precedence.

All exchange dependencies are stubbed. Tests do not connect to Delta, perform
network requests, or place/modify/cancel orders.
"""

import importlib.util
import json
import sys
import threading
import types
import unittest
from pathlib import Path
from unittest.mock import patch

MONITOR_PATH = Path(__file__).resolve().parent.parent / "Trade_Monitor_v2.py"


def load_monitor_module():
    fake_client_module = types.ModuleType("client")

    class FakeDeltaClient:
        def request(self, *args, **kwargs):
            raise AssertionError("REST request attempted in offline test")

    fake_client_module.DeltaClient = FakeDeltaClient

    fake_config_module = types.ModuleType("config")
    fake_config_module.settings = types.SimpleNamespace(
        DELTA_API_KEY="OFFLINE_TEST_KEY",
        DELTA_API_SECRET="OFFLINE_TEST_SECRET",
    )

    module_name = "trade_monitor_v3_reconciliation_under_test"
    spec = importlib.util.spec_from_file_location(module_name, MONITOR_PATH)
    module = importlib.util.module_from_spec(spec)

    with patch.dict(sys.modules, {
        "client": fake_client_module,
        "config": fake_config_module,
    }):
        spec.loader.exec_module(module)

    return module


class PerEntityPrecedenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module = load_monitor_module()

    def setUp(self):
        self.trade = {
            "symbol": "P-BTC-TEST",
            "product_id": 12345,
            "entry_order_id": 1001,
            "stop_loss_order_id": 1002,
            "target_order_id": 1003,
        }
        self.feed = self.module.PrivateAccountFeed(
            symbol=self.trade["symbol"],
            product_id=self.trade["product_id"],
            tracked_order_ids=(1001, 1002, 1003),
        )
        self.monitor = self.module.TradeMonitor.__new__(
            self.module.TradeMonitor
        )
        self.monitor.trade = self.trade
        self.monitor.symbol = self.trade["symbol"]
        self.monitor.product_id = self.trade["product_id"]
        self.monitor.private_feed = self.feed
        self.monitor.state_lock = threading.RLock()
        self.monitor.order_state = {}
        self.monitor.position_state = {"size": 0}
        self.monitor.last_private_order_versions = {
            1001: 0, 1002: 0, 1003: 0
        }
        self.monitor.last_private_position_version = 0
        self.monitor.last_rest_reconcile = 0.0

    def send(self, message):
        self.feed.on_message(None, json.dumps(message))

    def rest_results(self, entry=None, stop=None, target=None, position=None):
        return (
            entry or {"id": 1001, "state": "closed"},
            stop or {"id": 1002, "state": "closed"},
            target or {"id": 1003, "state": "pending"},
            position or {"size": 0},
        )

    def patch_rest(self, results, get_order_side_effect=None):
        entry, stop, target, position = results
        if get_order_side_effect is None:
            order_map = {1001: entry, 1002: stop, 1003: target}
            get_order_side_effect = lambda order_id: dict(order_map[order_id])
        return (
            patch.object(self.module, "get_order", side_effect=get_order_side_effect),
            patch.object(self.module, "get_position", return_value=dict(position)),
        )

    def test_unrelated_entry_event_does_not_replay_cached_stop_loss(self):
        self.send({
            "type": "orders", "symbol": "P-BTC-TEST", "action": "update",
            "seq_no": 1, "order_id": 1002, "state": "pending",
        })
        self.monitor.order_state[1002] = {"id": 1002, "state": "closed"}
        self.monitor.last_private_order_versions[1002] = 1

        self.send({
            "type": "orders", "symbol": "P-BTC-TEST", "action": "update",
            "seq_no": 2, "order_id": 1001, "state": "closed",
        })
        self.monitor.merge_private_events()

        self.assertEqual(self.monitor.order_state[1001]["state"], "closed")
        self.assertEqual(self.monitor.order_state[1002]["state"], "closed")

    def test_rest_baseline_consumes_old_cached_ws_event(self):
        self.send({
            "type": "orders", "symbol": "P-BTC-TEST", "action": "update",
            "seq_no": 1, "order_id": 1002, "state": "pending",
        })
        results = self.rest_results(
            stop={"id": 1002, "state": "closed", "unfilled_size": 0}
        )
        get_order_patch, get_position_patch = self.patch_rest(results)
        with get_order_patch, get_position_patch:
            self.monitor.reconcile_exchange()

        self.monitor.merge_private_events()
        self.assertEqual(self.monitor.order_state[1002]["state"], "closed")

    def test_new_stop_event_during_rest_wins_only_for_stop_order(self):
        results = self.rest_results(
            entry={"id": 1001, "state": "closed"},
            stop={"id": 1002, "state": "pending"},
            target={"id": 1003, "state": "open"},
        )

        def get_order_with_concurrent_stop_event(order_id):
            if order_id == 1001:
                self.send({
                    "type": "orders", "symbol": "P-BTC-TEST",
                    "action": "update", "seq_no": 1,
                    "order_id": 1002, "state": "closed",
                })
            return dict({1001: results[0], 1002: results[1], 1003: results[2]}[order_id])

        get_order_patch, get_position_patch = self.patch_rest(
            results, get_order_side_effect=get_order_with_concurrent_stop_event
        )
        with get_order_patch, get_position_patch:
            self.monitor.reconcile_exchange()

        self.assertEqual(self.monitor.order_state[1001]["state"], "closed")
        self.assertEqual(self.monitor.order_state[1002]["state"], "closed")
        self.assertEqual(self.monitor.order_state[1003]["state"], "open")

    def test_new_position_event_during_rest_wins_over_rest_position(self):
        results = self.rest_results(position={"size": 0})

        def get_order_with_position_event(order_id):
            if order_id == 1001:
                self.send({
                    "type": "positions", "action": "update",
                    "symbol": "P-BTC-TEST", "product_id": 12345,
                    "size": 1, "entry_price": "826",
                })
            return dict({1001: results[0], 1002: results[1], 1003: results[2]}[order_id])

        get_order_patch, get_position_patch = self.patch_rest(
            results, get_order_side_effect=get_order_with_position_event
        )
        with get_order_patch, get_position_patch:
            self.monitor.reconcile_exchange()

        self.assertEqual(self.monitor.position_state["size"], 1)
        self.assertEqual(self.monitor.position_state["entry_price"], "826")

    def test_new_event_after_rest_is_applied_to_its_own_entity(self):
        results = self.rest_results(stop={"id": 1002, "state": "closed"})
        get_order_patch, get_position_patch = self.patch_rest(results)
        with get_order_patch, get_position_patch:
            self.monitor.reconcile_exchange()

        self.send({
            "type": "orders", "symbol": "P-BTC-TEST", "action": "update",
            "seq_no": 1, "order_id": 1002, "state": "open",
        })
        self.monitor.merge_private_events()
        self.assertEqual(self.monitor.order_state[1002]["state"], "open")

    def test_position_event_is_not_replayed_after_rest_refresh(self):
        self.send({
            "type": "positions", "action": "update",
            "symbol": "P-BTC-TEST", "product_id": 12345, "size": 1,
        })
        results = self.rest_results(position={"size": 0})
        get_order_patch, get_position_patch = self.patch_rest(results)
        with get_order_patch, get_position_patch:
            self.monitor.reconcile_exchange()

        self.monitor.merge_private_events()
        self.assertEqual(self.monitor.position_state["size"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)