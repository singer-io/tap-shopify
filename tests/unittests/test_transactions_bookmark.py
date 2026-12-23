import re
import unittest
from unittest.mock import patch

from singer import utils

from tap_shopify.context import Context
from tap_shopify.streams import transactions as transactions_module
from tap_shopify.streams.transactions import Transactions

QUERY_WINDOW = re.compile(r"updated_at:>='([^']+)' AND updated_at:<'([^']+)'")


def _order(order_id, updated_at, *txns):
    """An order node as the GraphQL query returns it; txns are (id, createdAt) pairs."""
    return {
        "id": order_id,
        "updatedAt": updated_at,
        "transactions": [{"id": txn_id, "createdAt": created_at} for txn_id, created_at in txns],
    }


class FakeShop:
    """Serves orders the way Shopify does: filtered by the updated_at window, sorted by
    updatedAt and paginated. Orders in `unindexed` exist but are not searchable yet."""

    def __init__(self, orders, page_size=250):
        self.orders = list(orders)
        self.page_size = page_size
        self.unindexed = set()
        self.fail_on_call = None
        self.queries = []

    def call_api(self, query_params, query=None, data_key=None):  # pylint: disable=unused-argument
        self.queries.append(query_params["query"])
        if self.fail_on_call == len(self.queries):
            raise RuntimeError("sync interrupted")

        start, end = (utils.strptime_with_tz(value)
                      for value in QUERY_WINDOW.search(query_params["query"]).groups())
        matching = sorted(
            (order for order in self.orders
             if order["id"] not in self.unindexed
             and start <= utils.strptime_with_tz(order["updatedAt"]) < end),
            key=lambda order: utils.strptime_with_tz(order["updatedAt"]))

        offset = int(query_params.get("after") or 0)
        page = matching[offset:offset + self.page_size]
        has_next_page = offset + self.page_size < len(matching)
        return {
            "edges": [{"node": order} for order in page],
            "pageInfo": {"hasNextPage": has_next_page,
                         "endCursor": str(offset + self.page_size) if has_next_page else None},
        }


class TransactionsTestCase(unittest.TestCase):
    BOOKMARK = "2025-03-21T11:12:31.000000Z"

    def setUp(self):
        # Patch shared Context attributes so they are restored after each test.
        for attr, value in (
            ("config", {"start_date": "2025-01-01T00:00:00Z"}),
            ("state", {"bookmarks": {"transactions": {"createdAt": self.BOOKMARK}}}),
            ("get_unselected_fields", lambda name: []),
        ):
            patcher = patch.object(Context, attr, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def sync(self, shop, now="2025-03-25T00:00:00Z"):
        """Runs one sync against the shop and returns the emitted transaction ids."""
        emitted = []
        stream = Transactions()
        stream.date_window_size = 30
        with patch.object(Transactions, "call_api", side_effect=shop.call_api), \
                patch.object(Transactions, "transform_object", side_effect=lambda o: o), \
                patch("tap_shopify.streams.transactions.utils.now",
                      return_value=utils.strptime_with_tz(now)), \
                patch("singer.write_state"):
            try:
                for record in stream.get_objects():
                    emitted.append(record["id"])
            except RuntimeError:
                pass
        return emitted

    @property
    def state(self):
        return Context.state["bookmarks"]["transactions"]


class TestTransactionsQuery(unittest.TestCase):
    """The query must not cap the number of transactions read per order."""

    def test_transactions_are_requested_without_a_size_limit(self):
        # `Order.transactions` is a plain list with no cursor, so a `first` argument
        # would silently drop the transactions beyond it.
        query = Transactions().get_query()
        self.assertRegex(query, r"\btransactions\s*\{")
        self.assertNotRegex(query, r"\btransactions\s*\(")


class TestTransactionsLateArrival(TransactionsTestCase):
    """SUPPORT-12618: a transaction created before its parent order must not be dropped."""

    def test_transaction_created_before_its_order_is_emitted(self):
        # Timeline of order US-111273: the bookmark had already moved past the
        # transaction (00:24) when its order was created (01:01).
        self.state["createdAt"] = "2026-09-03T00:31:00.000000Z"
        shop = FakeShop([_order("o1", "2026-09-03T01:01:17Z", ("t1", "2026-09-03T00:24:36Z"))])
        self.assertEqual(self.sync(shop, now="2026-09-04T00:30:00Z"), ["t1"])

    def test_bookmark_follows_max_transaction_createdat(self):
        shop = FakeShop([
            _order("o1", "2025-03-22T09:00:00Z", ("t1", "2021-04-16T19:43:58Z")),
            _order("o2", "2025-03-22T10:00:00Z", ("t2", "2025-03-22T10:00:00Z")),
        ])
        self.assertEqual(self.sync(shop), ["t1", "t2"])
        self.assertEqual(self.state["createdAt"], "2025-03-22T10:00:00.000000Z")

    def test_bookmark_not_moved_backwards_by_old_transactions(self):
        shop = FakeShop([_order("o1", "2025-03-22T09:00:00Z", ("t1", "2021-04-16T19:43:58Z"))])
        self.sync(shop)
        self.assertEqual(self.state["createdAt"], self.BOOKMARK)

    def test_created_at_stays_first_bookmark_key(self):
        Context.state["bookmarks"] = {}
        self.sync(FakeShop([]))
        self.assertEqual(list(self.state)[0], "createdAt")

    def test_nothing_written_if_clock_is_behind_the_window(self):
        self.sync(FakeShop([]), now="2025-03-20T00:00:00Z")
        self.assertEqual(self.state, {"createdAt": self.BOOKMARK})

    def test_order_fields_survive_field_selection(self):
        # Field selection only prunes the transaction's own fields.
        query = Transactions().remove_fields_from_query(["id", "order", "kind"])
        order_selection = query[query.index("node {"):query.index("transactions {")]
        self.assertIn("id", order_selection)
        self.assertIn("updatedAt", order_selection)


class TestOrderWindow(TransactionsTestCase):
    """The parent-order cursor, its lookback and the orders remembered inside it."""

    def test_first_window_starts_lookback_before_bookmark_without_order_window(self):
        shop = FakeShop([])
        self.sync(shop)
        self.assertIn("updated_at:>='2025-03-21 10:12:31", shop.queries[0])

    def test_window_starts_lookback_before_order_cursor(self):
        self.state["order_window"] = {
            "bookmark": self.BOOKMARK, "updated_at": "2025-03-24T08:00:00.000000Z", "synced": {}}
        shop = FakeShop([])
        self.sync(shop)
        self.assertIn("updated_at:>='2025-03-24 07:00:00", shop.queries[0])

    def test_order_cursor_follows_newest_order_seen_not_window_end(self):
        shop = FakeShop([_order("o1", "2025-03-24T10:00:00Z", ("t1", "2025-03-24T10:00:00Z"))])
        self.sync(shop, now="2025-03-25T00:00:00Z")
        self.assertEqual(self.state["order_window"], {
            "bookmark": "2025-03-24T10:00:00.000000Z",
            "updated_at": "2025-03-24T10:00:00.000000Z",
            "synced": {"o1": ["2025-03-24T10:00:00Z", 1]},
        })

    def test_order_cursor_does_not_move_when_no_order_is_returned(self):
        self.sync(FakeShop([]))
        self.assertEqual(self.state["order_window"]["updated_at"], self.BOOKMARK)

    def test_unchanged_order_is_not_re_emitted(self):
        """An order updated after the latest transaction must not be re-sent every sync."""
        shop = FakeShop([_order("o1", "2025-03-24T10:00:00Z", ("t1", "2021-04-16T19:43:58Z"))])
        self.assertEqual(self.sync(shop, now="2025-03-25T00:00:00Z"), ["t1"])
        # createdAt did not move: a window anchored on createdAt would re-read and
        # re-send o1 on every sync. The order cursor is what keeps the next syncs quiet.
        self.assertEqual(self.state["createdAt"], self.BOOKMARK)

        self.assertEqual(self.sync(shop, now="2025-03-26T00:00:00Z"), [])
        self.assertEqual(self.sync(shop, now="2025-03-27T00:00:00Z"), [])

    def test_updated_order_is_emitted_again_with_all_its_transactions(self):
        shop = FakeShop([_order("o1", "2025-03-24T10:00:00Z", ("t1", "2025-03-24T10:00:00Z"))])
        self.sync(shop, now="2025-03-25T00:00:00Z")

        shop.orders = [_order("o1", "2025-03-25T09:00:00Z",
                              ("t1", "2025-03-24T10:00:00Z"), ("t2", "2025-03-25T09:00:00Z"))]
        self.assertEqual(self.sync(shop, now="2025-03-26T00:00:00Z"), ["t1", "t2"])

    def test_transaction_visible_after_its_order_was_read_is_emitted(self):
        """Shopify can expose an order before its child transaction: the order is read
        with an incomplete list, and the transaction appears without updatedAt moving."""
        shop = FakeShop([_order("o1", "2025-03-24T10:00:00Z", ("t1", "2025-03-24T09:59:58Z"))])
        self.assertEqual(self.sync(shop, now="2025-03-24T10:00:30Z"), ["t1"])

        # t2 becomes visible; the order's updatedAt is unchanged.
        shop.orders = [_order("o1", "2025-03-24T10:00:00Z",
                              ("t1", "2025-03-24T09:59:58Z"), ("t2", "2025-03-24T10:00:00Z"))]
        self.assertEqual(self.sync(shop, now="2025-03-24T10:30:00Z"), ["t1", "t2"])
        self.assertEqual(self.state["order_window"]["synced"],
                         {"o1": ["2025-03-24T10:00:00Z", 2]})
        self.assertEqual(self.sync(shop, now="2025-03-24T11:00:00Z"), [])

    def test_synced_entries_in_an_unknown_shape_are_dropped(self):
        self.state["order_window"] = {
            "bookmark": self.BOOKMARK, "updated_at": "2025-03-24T10:00:00.000000Z",
            "synced": {"o1": "2025-03-24T10:00:00Z"}}
        shop = FakeShop([_order("o1", "2025-03-24T10:00:00Z", ("t1", "2025-03-24T10:00:00Z"))])
        self.assertEqual(self.sync(shop), ["t1"])
        self.assertEqual(self.state["order_window"]["synced"],
                         {"o1": ["2025-03-24T10:00:00Z", 1]})

    def test_order_indexed_late_within_lookback_is_emitted_by_next_sync(self):
        """Shopify's search index lags: an order missing from one sync must not be lost."""
        shop = FakeShop([
            _order("late", "2025-03-24T09:30:00Z", ("t-late", "2025-03-24T09:30:00Z")),
            _order("o1", "2025-03-24T10:00:00Z", ("t1", "2025-03-24T10:00:00Z")),
        ])
        shop.unindexed = {"late"}
        self.assertEqual(self.sync(shop, now="2025-03-24T10:05:00Z"), ["t1"])

        shop.unindexed = set()
        self.assertEqual(self.sync(shop, now="2025-03-24T11:05:00Z"), ["t-late"])
        self.assertEqual(self.sync(shop, now="2025-03-24T12:05:00Z"), [])

    def test_order_indexed_later_than_lookback_is_not_recovered(self):
        """Pins the documented limit: the lookback only covers LOOKBACK_WINDOW."""
        shop = FakeShop([
            _order("late", "2025-03-24T08:30:00Z", ("t-late", "2025-03-24T08:30:00Z")),
            _order("o1", "2025-03-24T10:00:00Z", ("t1", "2025-03-24T10:00:00Z")),
        ])
        shop.unindexed = {"late"}
        self.sync(shop, now="2025-03-24T10:05:00Z")

        shop.unindexed = set()
        self.assertEqual(self.sync(shop, now="2025-03-24T11:05:00Z"), [])

    def test_synced_orders_are_pruned_to_the_lookback(self):
        shop = FakeShop([
            _order("o1", "2025-03-24T08:00:00Z", ("t1", "2025-03-24T08:00:00Z")),
            _order("o2", "2025-03-24T09:30:00Z", ("t2", "2025-03-24T09:30:00Z")),
            _order("o3", "2025-03-24T10:00:00Z", ("t3", "2025-03-24T10:00:00Z")),
        ])
        self.sync(shop)
        self.assertEqual(self.state["order_window"]["synced"], {
            "o2": ["2025-03-24T09:30:00Z", 1], "o3": ["2025-03-24T10:00:00Z", 1]})

    def test_synced_orders_are_capped_and_overflow_is_re_emitted_not_skipped(self):
        shop = FakeShop([
            _order("o1", "2025-03-24T09:40:00Z", ("t1", "2025-03-24T09:40:00Z")),
            _order("o2", "2025-03-24T09:50:00Z", ("t2", "2025-03-24T09:50:00Z")),
            _order("o3", "2025-03-24T10:00:00Z", ("t3", "2025-03-24T10:00:00Z")),
        ])
        with patch.object(transactions_module, "MAX_SYNCED_ORDERS", 2):
            self.sync(shop, now="2025-03-25T00:00:00Z")
            self.assertEqual(sorted(self.state["order_window"]["synced"]), ["o2", "o3"])
            self.assertEqual(self.sync(shop, now="2025-03-26T00:00:00Z"), ["t1"])

    def test_synced_orders_stay_bounded_within_a_long_window(self):
        shop = FakeShop([
            _order(f"gid://shopify/Order/{n}", f"2025-03-24T09:{n}:00Z",
                   (f"t{n}", f"2025-03-24T09:{n}:00Z"))
            for n in range(10, 20)])
        with patch.object(transactions_module, "MAX_SYNCED_ORDERS", 2):
            emitted = self.sync(shop)
        self.assertEqual(emitted, [f"t{n}" for n in range(10, 20)])
        # Only the two newest orders are remembered, keyed by their numeric id.
        self.assertEqual(self.state["order_window"]["synced"], {
            "18": ["2025-03-24T09:18:00Z", 1], "19": ["2025-03-24T09:19:00Z", 1]})

    def test_legacy_order_updated_at_key_is_ignored_and_removed(self):
        self.state["order_updated_at"] = "2025-03-24T23:00:00.000000Z"
        shop = FakeShop([_order("o1", "2025-03-22T09:00:00Z", ("t1", "2025-03-22T09:00:00Z"))])
        self.assertEqual(self.sync(shop), ["t1"])
        self.assertIn("updated_at:>='2025-03-21 10:12:31", shop.queries[0])
        self.assertNotIn("order_updated_at", self.state)


class TestCursorResets(TransactionsTestCase):
    """Rewinding createdAt replays history; neither cursor ever moves backwards."""

    def setUp(self):
        super().setUp()
        self.shop = FakeShop([
            _order("o1", "2025-03-10T10:00:00Z", ("t1", "2025-03-10T10:00:00Z")),
            _order("o2", "2025-03-24T10:00:00Z", ("t2", "2025-03-24T10:00:00Z")),
        ])
        self.state["createdAt"] = "2025-03-01T00:00:00.000000Z"
        self.assertEqual(self.sync(self.shop, now="2025-03-25T00:00:00Z"), ["t1", "t2"])
        self.assertEqual(self.sync(self.shop, now="2025-03-26T00:00:00Z"), [])
        self.shop.queries.clear()

    def test_rewinding_created_at_alone_replays_history(self):
        self.state["createdAt"] = "2025-03-05T00:00:00.000000Z"
        self.assertEqual(self.sync(self.shop, now="2025-03-27T00:00:00Z"), ["t1", "t2"])
        self.assertIn("updated_at:>='2025-03-04 23:00:00", self.shop.queries[0])
        # The window is re-anchored to the new bookmark, so the next sync is quiet again.
        self.assertEqual(self.state["order_window"]["bookmark"], self.state["createdAt"])
        self.assertEqual(self.sync(self.shop, now="2025-03-28T00:00:00Z"), [])

    def test_removing_order_window_replays_from_created_at(self):
        del self.state["order_window"]
        self.assertEqual(self.sync(self.shop, now="2025-03-27T00:00:00Z"), ["t2"])
        self.assertIn("updated_at:>='2025-03-24 09:00:00", self.shop.queries[0])

    def test_created_at_ahead_of_clock_is_not_pulled_back(self):
        # createdAt is ahead of the clock while the order cursor is behind it.
        ahead = "2025-03-30T00:00:00.000000Z"
        self.state["createdAt"] = ahead
        self.state["order_window"]["bookmark"] = ahead
        self.shop.orders.append(_order("o3", "2025-03-26T12:00:00Z", ("t3", "2025-03-26T12:00:00Z")))

        self.assertEqual(self.sync(self.shop, now="2025-03-27T00:00:00Z"), ["t3"])
        self.assertEqual(self.state["createdAt"], ahead)
        self.assertEqual(self.state["order_window"]["updated_at"], "2025-03-26T12:00:00.000000Z")

    def test_order_cursor_ahead_of_clock_is_not_pulled_back(self):
        ahead = "2025-03-27T00:30:00.000000Z"
        self.state["order_window"]["updated_at"] = ahead
        created_at = self.state["createdAt"]

        self.sync(self.shop, now="2025-03-27T00:00:00Z")
        self.assertTrue(self.shop.queries, "the lookback should still be read")
        self.assertEqual(self.state["order_window"]["updated_at"], ahead)
        self.assertEqual(self.state["createdAt"], created_at)


class TestInterruptedSync(TransactionsTestCase):
    """A sync interrupted between windows resumes without losing or repeating records."""

    def setUp(self):
        super().setUp()
        Context.state["bookmarks"] = {}
        # Three 30-day windows from start_date (2025-01-01), two orders per page.
        self.shop = FakeShop([
            # window 1: two pages
            _order("o1", "2025-01-05T10:00:00Z", ("t1", "2025-01-05T10:00:00Z")),
            _order("o2", "2025-01-10T10:00:00Z",
                   ("t2", "2025-01-09T22:00:00Z"), ("t3", "2025-01-10T10:00:00Z")),
            _order("o3", "2025-01-20T09:30:00Z", ("t4", "2025-01-20T09:30:00Z")),
            _order("o4", "2025-01-20T10:00:00Z", ("t5", "2025-01-20T10:00:00Z")),
            # window 2: two pages
            _order("o5", "2025-02-10T10:00:00Z", ("t6", "2025-02-10T10:00:00Z")),
            _order("o6", "2025-02-15T10:00:00Z", ("t7", "2025-02-15T10:00:00Z")),
            _order("o7", "2025-02-20T10:00:00Z", ("t8", "2025-02-20T10:00:00Z")),
            # window 3
            _order("o8", "2025-03-10T10:00:00Z", ("t9", "2025-03-10T10:00:00Z")),
        ], page_size=2)
        self.all_ids = ["t1", "t2", "t3", "t4", "t5", "t6", "t7", "t8", "t9"]

    def test_uninterrupted_sync_emits_every_transaction_once(self):
        self.assertEqual(self.sync(self.shop), self.all_ids)

    def test_resumed_sync_emits_exactly_the_transactions_not_yet_checkpointed(self):
        # Calls: window 1 page 1, window 1 page 2, window 2 page 1, window 2 page 2 (fails).
        self.shop.fail_on_call = 4
        interrupted = self.sync(self.shop)
        self.assertEqual(interrupted, ["t1", "t2", "t3", "t4", "t5", "t6", "t7"])

        # Only window 1 was checkpointed: the cursor is its newest order, and the
        # orders inside the lookback (o3, o4) are remembered.
        self.assertEqual(self.state["createdAt"], "2025-01-20T10:00:00.000000Z")
        self.assertEqual(self.state["order_window"], {
            "bookmark": "2025-01-20T10:00:00.000000Z",
            "updated_at": "2025-01-20T10:00:00.000000Z",
            "synced": {"o3": ["2025-01-20T09:30:00Z", 1], "o4": ["2025-01-20T10:00:00Z", 1]},
        })

        self.shop.fail_on_call = None
        self.shop.queries.clear()
        resumed = self.sync(self.shop)

        # The resume re-reads the lookback (o3, o4) without re-sending it, and emits
        # all of the interrupted window 2 plus window 3.
        self.assertIn("updated_at:>='2025-01-20 09:00:00", self.shop.queries[0])
        self.assertEqual(resumed, ["t6", "t7", "t8", "t9"])
        self.assertEqual(sorted(set(interrupted) | set(resumed)), self.all_ids)
        self.assertEqual(self.state["createdAt"], "2025-03-10T10:00:00.000000Z")
        self.assertEqual(self.state["order_window"]["updated_at"], "2025-03-10T10:00:00.000000Z")


if __name__ == "__main__":
    unittest.main()
