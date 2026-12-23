from datetime import timedelta
import singer
from singer import metrics, utils
from tap_shopify.context import Context
from tap_shopify.streams.base import Stream

LOGGER = singer.get_logger()

# Shopify serves `orders(query: "updated_at:...")` from an eventually consistent search
# index with no published delay SLA, so an order can become searchable some time after
# it was updated. Every sync therefore re-reads the orders updated in the last
# LOOKBACK_WINDOW before the cursor. An order that surfaces later than that is not
# picked up until it is updated again (or the stream is reset).
# The lookback also covers Shopify updating the parent order shortly before its child
# transactions become visible, which the previous one-minute overlap was there for: an
# order read inside the lookback is emitted again if its transaction count has changed,
# even when its updatedAt has not.
LOOKBACK_WINDOW = timedelta(hours=1)
# Upper bound on the orders remembered in state for the lookback. Beyond it, the oldest
# entries are forgotten: those orders are re-emitted (deduplicated downstream on the
# transaction id) rather than skipped.
MAX_SYNCED_ORDERS = 10000


class Transactions(Stream):
    """Stream class for Shopify transactions.

    Transactions are only reachable through their parent order, so orders are selected
    by `updated_at` and every transaction of a selected order is emitted. A transaction
    can be created before its order exists (payment-first gateways), so the
    transaction's own `createdAt` is never used to decide what to emit.

    State kept under bookmarks.transactions:
        createdAt     max transaction createdAt emitted (the replication key bookmark).
        order_window  the parent-order cursor:
            bookmark    the createdAt value this window was saved with. If createdAt is
                        changed by hand (e.g. rewound to replay history), the two no
                        longer match and the window is discarded, so the sync restarts
                        from createdAt. Removing order_window has the same effect.
            updated_at  max order updatedAt seen so far; the next sync starts
                        LOOKBACK_WINDOW before it.
            synced      {order id: [updatedAt, transaction count]} for orders inside
                        the lookback that were already emitted, so re-reading the
                        lookback does not re-emit an order that has not changed. The
                        count catches a transaction that becomes visible after its
                        order was read without the order's updatedAt changing. Ids are
                        stored without the "gid://shopify/Order/" prefix to keep state
                        small.
    """

    name = "transactions"
    data_key = "orders"
    child_data_key = "transactions"
    replication_key = "createdAt"
    order_window_key = "order_window"
    # Written only by pre-release (PR-alpha) builds of this stream; superseded by
    # order_window. It is ignored on read and removed from state on the next write.
    legacy_order_cursor_key = "order_updated_at"

    def _get_record_node_path(self):
        # Transaction records live at orders.edges.node.transactions { FIELDS },
        # not at the standard edges.node depth.
        return ("orders", "edges", "node", "transactions")

    def get_order_window(self):
        """
        Returns the parent-order cursor and the orders already emitted in its lookback.

        Falls back to the createdAt bookmark with nothing remembered when there is no
        usable window: state written before order_window existed, no state at all, or a
        createdAt bookmark that was changed since the window was saved.

        Returns:
            tuple: (datetime order cursor, dict of order id -> [updatedAt, count])
        """
        stream_state = Context.state.get("bookmarks", {}).get(self.name, {})
        window = stream_state.get(self.order_window_key)

        if isinstance(window, dict) and window.get("updated_at"):
            if window.get("bookmark") == stream_state.get(self.replication_key):
                # Entries in any other shape are dropped, which only means those
                # orders are emitted again.
                synced = {
                    order_id: entry
                    for order_id, entry in (window.get("synced") or {}).items()
                    if isinstance(entry, list) and len(entry) == 2}
                return utils.strptime_with_tz(window["updated_at"]), synced
            LOGGER.info(
                "transactions: %s bookmark changed since %s was saved; "
                "restarting the order window from the %s bookmark",
                self.replication_key, self.order_window_key, self.replication_key)

        return self.get_bookmark(), {}

    @staticmethod
    def prune_synced_orders(synced_orders, order_cursor):
        """
        Keeps only the orders a later sync can fetch again (updated within
        LOOKBACK_WINDOW of the cursor), capped at the MAX_SYNCED_ORDERS newest.
        """
        cutoff = order_cursor - LOOKBACK_WINDOW
        kept = [(utils.strptime_with_tz(entry[0]), order_id, entry)
                for order_id, entry in synced_orders.items()]
        kept = sorted(item for item in kept if item[0] >= cutoff)
        return {order_id: entry for _, order_id, entry in kept[-MAX_SYNCED_ORDERS:]}

    def write_bookmarks(self, created_at, order_cursor, synced_orders):
        """
        Writes the createdAt bookmark and the order window in a single state message,
        so the window's "bookmark" always equals the createdAt it was saved with.
        """
        created_at = utils.strftime(created_at)
        # createdAt is written first so it stays the first key of the stream's state.
        singer.write_bookmark(Context.state, self.name, self.replication_key, created_at)
        singer.write_bookmark(Context.state, self.name, self.order_window_key, {
            "bookmark": created_at,
            "updated_at": utils.strftime(order_cursor),
            # A copy: the caller keeps adding the next window's orders to its dict, and
            # those must not reach state before that window is complete.
            "synced": dict(synced_orders),
        })
        Context.state["bookmarks"][self.name].pop(self.legacy_order_cursor_key, None)
        singer.write_state(Context.state)

    # pylint: disable=W0221
    def get_query_params(self, updated_at_min, updated_at_max, cursor=None):
        """
        Construct query parameters for GraphQL requests.

        Args:
            updated_at_min (str): Minimum updated_at timestamp.
            updated_at_max (str): Maximum updated_at timestamp.
            cursor (str): Pagination cursor, if any.

        Returns:
            dict: Dictionary of query parameters.
        """
        parent_filter_key = "updated_at"
        query = (
            f"{parent_filter_key}:>='{updated_at_min}' "
            f"AND {parent_filter_key}:<'{updated_at_max}'"
        )
        params = {
            "query": query,
            "first": self.results_per_page,
        }

        if cursor:
            params["after"] = cursor
        return params

    # pylint: disable=too-many-locals
    def get_objects(self):
        """
        Fetch transaction objects within date windows, yielding each transaction individually.

        Orders are read in `updated_at` windows of date_window_size days, starting
        LOOKBACK_WINDOW before the order cursor. Every transaction of an order is
        emitted, unless the order was already emitted with the same updatedAt and
        the same number of transactions (the lookback re-reading it). Both bookmarks
        are written after each window, so an
        interrupted sync resumes from the last completed window.

        Yields:
            dict: Transformed transaction object.
        """
        initial_bookmark = current_bookmark = self.get_bookmark()
        order_cursor, synced_orders = self.get_order_window()
        max_order_updated_at = order_cursor
        # Start LOOKBACK_WINDOW before the cursor: orders updated just before the last
        # sync may not have been searchable yet (see LOOKBACK_WINDOW).
        last_updated_at = order_cursor - LOOKBACK_WINDOW
        sync_start = utils.now().replace(microsecond=0)
        query = self.remove_fields_from_query(Context.get_unselected_fields(self.name))

        while last_updated_at < sync_start:
            date_window_end = last_updated_at + timedelta(days=self.date_window_size)
            query_end = min(sync_start, date_window_end)
            cursor = None

            while True:
                query_params = self.get_query_params(last_updated_at, query_end, cursor)

                with metrics.http_request_timer(self.name):
                    data = self.call_api(query_params, query=query)

                edges = data.get("edges", [])
                for edge in edges:
                    node = edge.get("node", {})
                    order_updated_at = node.get("updatedAt")
                    # "gid://shopify/Order/123" -> "123"
                    order_id = (node.get("id") or "").rsplit("/", 1)[-1]
                    child_objects = node.get(self.child_data_key, [])
                    synced_entry = [order_updated_at, len(child_objects)]

                    if order_updated_at:
                        max_order_updated_at = max(
                            max_order_updated_at, utils.strptime_with_tz(order_updated_at))
                        # Already emitted with this updatedAt and this many transactions
                        # by an earlier window or sync: this is the lookback re-reading
                        # an unchanged order. A different count means a transaction
                        # became visible after the order was read, so emit it again.
                        if order_id and synced_orders.get(order_id) == synced_entry:
                            continue

                    # Emit every transaction of the order. Do not filter on the
                    # transaction's own createdAt: a transaction can predate its parent
                    # order (e.g. payment-first flows), so the createdAt bookmark may
                    # already be past it when the order becomes visible.
                    for child_obj in child_objects:
                        replication_value = utils.strptime_with_tz(child_obj[self.replication_key])
                        current_bookmark = max(current_bookmark, replication_value)
                        yield self.transform_object(child_obj)

                    if order_id and order_updated_at:
                        synced_orders[order_id] = synced_entry
                        # Orders arrive sorted by updatedAt, so anything that has fallen
                        # out of the lookback can be dropped as we go; this keeps a long
                        # historical window from holding every order in memory.
                        if len(synced_orders) > 2 * MAX_SYNCED_ORDERS:
                            synced_orders = self.prune_synced_orders(
                                synced_orders, max_order_updated_at)

                page_info = data.get("pageInfo", {})
                cursor = page_info.get("endCursor")
                if not page_info.get("hasNextPage", False):
                    break

            last_updated_at = query_end
            # Neither cursor moves backwards or beyond the sync start time. The order
            # cursor follows the newest order actually returned, not the window end: an
            # order that is not searchable yet must stay inside a later sync's lookback.
            order_cursor = max(order_cursor, min(sync_start, max_order_updated_at))
            synced_orders = self.prune_synced_orders(synced_orders, order_cursor)
            self.write_bookmarks(
                max(initial_bookmark, min(sync_start, current_bookmark)),
                order_cursor,
                synced_orders)

    def get_query(self):
        """
        Returns query for fetching transactions.

        Note:
            `Order.transactions` is a plain list, not a paginated connection, and its
            `first` argument only truncates the result. It is requested without `first`
            so that every transaction on the order is returned.

            The order's own `id` and `updatedAt` drive the order window (see
            get_objects). They are not part of the transaction record and are not
            removed by field selection, which only prunes the transaction's fields.

        Returns:
            str: GraphQL query string.
        """
        return """
            query GetTransactions($first: Int!, $after: String, $query: String) {
            orders(first: $first, after: $after, query: $query, sortKey: UPDATED_AT) {
                edges {
                node {
                    id
                    updatedAt
                    transactions {
                    accountNumber
                    amountRoundingSet {
                        presentmentMoney {
                        amount
                        currencyCode
                        }
                        shopMoney {
                        amount
                        currencyCode
                        }
                    }
                    amountSet {
                        presentmentMoney {
                        amount
                        currencyCode
                        }
                        shopMoney {
                        amount
                        currencyCode
                        }
                    }
                    authorizationCode
                    authorizationExpiresAt
                    createdAt
                    errorCode
                    formattedGateway
                    gateway
                    id
                    kind
                    manualPaymentGateway
                    maximumRefundableV2 {
                        amount
                        currencyCode
                    }
                    multiCapturable
                    order {
                        id
                    }
                    parentTransaction {
                        accountNumber
                        createdAt
                        id
                        status
                        paymentId
                        processedAt
                        amountSet {
                        presentmentMoney {
                            amount
                            currencyCode
                        }
                        shopMoney {
                            amount
                            currencyCode
                        }
                        }
                    }
                    paymentId
                    processedAt
                    receiptJson
                    settlementCurrency
                    settlementCurrencyRate
                    shopifyPaymentsSet {
                        extendedAuthorizationSet {
                        extendedAuthorizationExpiresAt
                        standardAuthorizationExpiresAt
                        }
                        refundSet {
                        acquirerReferenceNumber
                        }
                    }
                    status
                    test
                    totalUnsettledSet {
                        presentmentMoney {
                        amount
                        currencyCode
                        }
                        shopMoney {
                        amount
                        currencyCode
                        }
                    }
                    fees {
                        id
                        rate
                        rateName
                        taxAmount {
                        amount
                        currencyCode
                        }
                        type
                        flatFeeName
                        amount {
                        amount
                        currencyCode
                        }
                        flatFee {
                        amount
                        currencyCode
                        }
                    }
                    manuallyCapturable
                    paymentDetails {
                        ... on CardPaymentDetails {
                        avsResultCode
                        bin
                        company
                        cvvResultCode
                        expirationMonth
                        expirationYear
                        name
                        number
                        paymentMethodName
                        wallet
                        }
                        ... on LocalPaymentMethodsPaymentDetails {
                        paymentDescriptor
                        paymentMethodName
                        }
                        ... on ShopPayInstallmentsPaymentDetails {
                        paymentMethodName
                        }
                    }
                    }
                }
                }
                pageInfo {
                endCursor
                hasNextPage
                }
            }
            }
        """


Context.stream_objects["transactions"] = Transactions
