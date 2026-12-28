from copy import deepcopy
from contextlib import closing
from datetime import timedelta
import hashlib
import json
import sqlite3
import tempfile
import time

import backoff
import requests
import singer
from graphql import parse, print_ast, visit
from graphql.language import (
    ArgumentNode, FieldNode, NameNode, SelectionSetNode, StringValueNode, Visitor,
)
from singer import metrics, utils
from tap_shopify.client import SHOPIFY_API_VERSION
from tap_shopify.context import Context
from tap_shopify.exceptions import BulkOperationInProgressError, ShopifyAPIError
from tap_shopify.streams.base import Stream

LOGGER = singer.get_logger()

# Shopify rejects nodes(ids:) with more than 250 ids.
MAX_NODES_PER_QUERY = 250
# How many held runs an order may stay mismatched before it is fetched by id.
MAX_HOLD_RETRIES = 3
# Caps how many order ids a single log line lists.
MAX_LOGGED_IDS = 20
# Keeps each by-id connection page under Shopify's 1000-point query cost limit.
FULL_RECORD_PAGE_SIZE = 50
# GraphQL type of the nodes of connections that have connections of their own.
NESTED_TYPES = {"fulfillments": "Fulfillment"}

UPDATED_AT_QUERY = """query fulfillmentOrdersUpdatedAt($ids: [ID!]!) {
    nodes(ids: $ids) { ... on FulfillmentOrder { id updatedAt } }
}"""


class FulfillmentOrders(Stream):
    """Stream class for Shopify fulfillment_orders."""

    name = "fulfillment_orders"
    data_key = "fulfillmentOrders"
    replication_key = "updatedAt"

    def get_bulk_queries(self):
        """Split supported selected fields into bounded bulk query selections."""
        document = parse(self.remove_fields_from_query(Context.get_unselected_fields(self.name)))
        root = document.definitions[0].selection_set.selections[0]
        fields = root.selection_set.selections[0].selection_set.selections[0].selection_set
        # Shopify bulk queries allow at most 5 connections and 2 levels of nesting per query,
        # so the connection fields are split across queries: the first one also carries all
        # scalar/object fields, the second one only `fulfillments` (already at the 5-connection
        # limit). `locationsForMove` is excluded because it does not implement Node and
        # cannot be exported in bulk; it is fetched per order in get_locations_for_move().
        groups = (
            {"merchantRequests", "fulfillmentOrdersForMerge"},
            {"fulfillments"},
        )
        connections = {
            "fulfillmentOrders", "merchantRequests", "fulfillmentOrdersForMerge",
            "locationsForMove", "availableLineItems", "unavailableLineItems",
            "fulfillments", "fulfillmentLineItems", "events",
        }

        class BulkSelection(Visitor):
            def enter_field(self, node, *_):
                if node.name.value == "pageInfo":
                    return self.REMOVE
                return None

            def leave_field(self, node, *_):
                if node.name.value == "nodes":
                    return FieldNode(
                        name=NameNode(value="edges"),
                        selection_set=SelectionSetNode(selections=(FieldNode(
                            name=NameNode(value="node"), selection_set=node.selection_set,
                        ),)),
                    )
                if node.name.value in connections:
                    node.arguments = tuple(
                        argument for argument in node.arguments
                        if argument.name.value not in {"first", "after", "sortKey"}
                    )
                    child = node.selection_set.selections[0].selection_set.selections[0]
                    child.selection_set = SelectionSetNode(selections=(
                        *child.selection_set.selections,
                        FieldNode(
                            alias=NameNode(value=f"bulk_{node.name.value}"),
                            name=NameNode(value="__typename"),
                        ),
                    ))
                return None

        queries = []
        all_children = set().union(*groups, {"locationsForMove"})
        for index, group in enumerate(groups):
            selected = tuple(
                field for field in fields.selections
                if field.name.value in {"id", "updatedAt"}
                or field.name.value in group
                or (index == 0 and field.name.value not in all_children)
            )
            if index and not any(field.name.value in group for field in selected):
                continue
            bulk_document = deepcopy(document)
            bulk_operation = bulk_document.definitions[0]
            bulk_operation.variable_definitions = ()
            bulk_root = bulk_operation.selection_set.selections[0]
            bulk_root.selection_set.selections[0].selection_set.selections[0].selection_set = (
                SelectionSetNode(selections=deepcopy(selected))
            )
            bulk_root.arguments = tuple(
                argument for argument in bulk_root.arguments
                if argument.name.value == "includeClosed"
            )
            queries.append(print_ast(visit(bulk_document, BulkSelection())))
        return queries

    @backoff.on_exception(
        backoff.expo, requests.exceptions.RequestException, max_tries=5,
        giveup=lambda error: (
            error.response is not None
            and error.response.status_code < 500
            and error.response.status_code != 429
        ),
    )
    def bulk_request(self, query, variables=None):
        """Use the fulfillment API version for both submission and polling."""
        url = (
            f"https://{Context.config['shop']}.myshopify.com"
            f"/admin/api/{SHOPIFY_API_VERSION}/graphql.json"
        )
        for attempt in range(2):
            headers = {
                "Content-Type": "application/json",
                "X-Shopify-Access-Token": (
                    Context.config.get("access_token") or Context.config.get("api_key")
                ),
            }
            with requests.post(
                url, headers=headers, json={"query": query, "variables": variables},
                timeout=self.request_timeout,
            ) as response:
                if response.status_code == 401 and attempt == 0 and Context.client:
                    Context.client.refresh_token()
                    Context.client.reinitialize_session()
                    Context.config["access_token"] = Context.client.access_token
                    continue
                response.raise_for_status()
                result = response.json()
            if not isinstance(result, dict) or result.get("errors"):
                raise ShopifyAPIError(f"Fulfillment GraphQL error: {result}")
            return result.get("data", {})
        raise ShopifyAPIError("Unable to authenticate fulfillment bulk request")

    @backoff.on_exception(
        backoff.expo, BulkOperationInProgressError,
        max_tries=7, factor=10, jitter=None,
    )
    def submit_bulk_query(self, query_string):
        data = self.bulk_request("""
            mutation bulkOperationRunQuery($query: String!) {
                bulkOperationRunQuery(query: $query, groupObjects: true) {
                    bulkOperation { id status }
                    userErrors { field message }
                }
            }
        """, {"query": query_string})
        result = data.get("bulkOperationRunQuery") or {}
        errors = result.get("userErrors") or []
        if errors:
            if any("already in progress" in error.get("message", "").lower()
                   or "maximum" in error.get("message", "").lower()
                   and "bulk" in error.get("message", "").lower()
                   for error in errors):
                raise BulkOperationInProgressError(str(errors))
            raise ShopifyAPIError(f"Fulfillment bulk query error: {errors}")
        operation = result.get("bulkOperation") or {}
        if not operation.get("id"):
            raise ShopifyAPIError(f"Invalid fulfillment bulk response: {data}")
        return operation

    def poll_bulk_completion(self, bulk_op_id, timeout=82800):
        started = time.monotonic()
        while time.monotonic() - started < timeout:
            data = self.bulk_request("""
                query fulfillmentBulkOperation($id: ID!) {
                    bulkOperation(id: $id) {
                        id status errorCode objectCount url
                    }
                }
            """, {"id": bulk_op_id})
            operation = data.get("bulkOperation")
            if not isinstance(operation, dict):
                self.clear_bulk_operation_state()
                raise ShopifyAPIError(f"Fulfillment bulk operation not found: {bulk_op_id}")
            status = operation.get("status")
            LOGGER.info("Fulfillment bulk operation %s: %s", bulk_op_id, status)
            if status == "COMPLETED":
                if not operation.get("url") and int(operation.get("objectCount") or 0):
                    raise ShopifyAPIError(f"Missing fulfillment bulk result URL: {bulk_op_id}")
                return operation.get("url")
            if status in {"FAILED", "CANCELED", "EXPIRED"}:
                bookmark = Context.state.get("bookmarks", {}).get(self.name, {})
                operations = bookmark.get("bulk_operation", {}).get("operations", {})
                for operation_state in operations.values():
                    if operation_state.get("id") == bulk_op_id:
                        operation_state["status"] = status
                singer.write_state(Context.state)
                raise ShopifyAPIError(
                    f"Fulfillment bulk operation {bulk_op_id}: {status}, "
                    f"error: {operation.get('errorCode')}"
                )
            if status not in {"CREATED", "RUNNING", "CANCELING"}:
                raise ShopifyAPIError(f"Unexpected fulfillment bulk status: {status}")
            time.sleep(60)
        raise ShopifyAPIError(f"Fulfillment bulk operation {bulk_op_id} timed out")

    @staticmethod
    def _connection_children(node):
        result = {}
        for field in node.selection_set.selections:
            if field.selection_set:
                edges = next((child for child in field.selection_set.selections
                              if child.name.value == "edges"), None)
                if edges:
                    result[field.name.value] = edges.selection_set.selections[0]
        return result

    @staticmethod
    def _parse_bulk_record(line):
        record = json.loads(line)
        if not isinstance(record, dict):
            raise ShopifyAPIError("Invalid fulfillment bulk JSONL record")
        parent_id = record.pop("__parentId", None)
        markers = [key for key in record if key.startswith("bulk_")]
        if len(markers) != 1:
            raise ShopifyAPIError(f"Missing fulfillment bulk connection marker: {record}")
        field_name = markers[0][5:]
        record.pop(markers[0])
        return record, parent_id, field_name

    def parse_bulk_jsonl(self, url, query):
        """Rebuild one root record at a time using connection markers and parent IDs."""
        root_node = (
            parse(query).definitions[0].selection_set.selections[0]
            .selection_set.selections[0].selection_set.selections[0]
        )
        current = None
        parents = {}
        with requests.get(url, stream=True, timeout=self.request_timeout) as response:
            if response.status_code in {403, 404}:
                self.clear_bulk_operation_state()
            response.raise_for_status()
            for line in response.iter_lines():
                if not line:
                    continue
                record, parent_id, field_name = self._parse_bulk_record(line)
                if parent_id is None:
                    if field_name != self.data_key or not record.get("id"):
                        raise ShopifyAPIError("Invalid fulfillment bulk root record")
                    if current is not None:
                        yield current
                    current = record
                    parents = {}
                    selection = root_node
                else:
                    parent = parents.get(parent_id)
                    if parent is None or field_name not in parent[1]:
                        raise ShopifyAPIError(f"Unknown fulfillment bulk parent: {parent_id}")
                    selection = parent[1][field_name]
                    parent[0][field_name].append(record)
                children = self._connection_children(selection)
                for child_name in children:
                    record[child_name] = []
                if children:
                    parents[record["id"]] = (record, children)
            if current is not None:
                yield current

    def clear_bulk_operation_state(self):
        bookmark = Context.state.get("bookmarks", {}).get(self.name, {})
        bookmark.pop("bulk_operation", None)
        singer.write_state(Context.state)

    def get_current_updated_at(self, ids):
        """Fetch the current updatedAt of fulfillment orders; deleted orders are omitted."""
        result = {}
        for start in range(0, len(ids), MAX_NODES_PER_QUERY):
            data = self.bulk_request(
                UPDATED_AT_QUERY, {"ids": ids[start:start + MAX_NODES_PER_QUERY]},
            )
            for node in data.get("nodes") or []:
                if node and node.get("id"):
                    result[node["id"]] = utils.strptime_with_tz(node[self.replication_key])
        return result

    def get_unconfirmed_departures(self, missing, window_end):
        """
        Return (id, updatedAt) of orders missing from a later bulk query that did not
        provably leave the window (e.g. search index lag or clock skew).
        """
        current = self.get_current_updated_at([record_id for record_id, _ in missing])
        unconfirmed = []
        for record_id, payload in missing:
            updated_at = current.get(record_id)
            if updated_at is None:
                LOGGER.warning("Fulfillment order %s no longer exists; skipping", record_id)
            elif updated_at >= window_end:
                LOGGER.warning(
                    "Skipping fulfillment order %s updated after the window end", record_id,
                )
            else:
                unconfirmed.append((
                    record_id,
                    utils.strptime_with_tz(json.loads(payload)[self.replication_key]),
                ))
        return unconfirmed

    def _load_bulk_results(self, database, queries, pending):
        """Run each window query sequentially and merge its records into the database."""
        for index, template in enumerate(queries):
            document = parse(template)
            root = document.definitions[0].selection_set.selections[0]
            root.arguments = (*root.arguments, ArgumentNode(
                name=NameNode(value="query"),
                value=StringValueNode(value=(
                    f"updated_at:>='{pending['window_start']}' AND "
                    f"updated_at:<'{pending['window_end']}'"
                )),
            ))
            query = print_ast(document)
            operation = pending["operations"].get(str(index))
            with metrics.http_request_timer(self.name):
                if not operation or operation.get("status") in {
                    "FAILED", "CANCELED", "EXPIRED",
                }:
                    operation = self.submit_bulk_query(query)
                    pending["operations"][str(index)] = operation
                    singer.write_state(Context.state)
                url = self.poll_bulk_completion(operation["id"])
                operation["status"] = "COMPLETED"
                singer.write_state(Context.state)
            if url:
                for record in self.parse_bulk_jsonl(url, query):
                    existing = database.execute(
                        "SELECT payload, parts, late FROM records WHERE id = ?",
                        (record["id"],),
                    ).fetchone()
                    merged = json.loads(existing[0]) if existing else {}
                    merged.update(record)
                    database.execute(
                        "INSERT OR REPLACE INTO records VALUES (?, ?, ?, ?)",
                        (record["id"], json.dumps(merged),
                         existing[1] + 1 if existing else 1,
                         existing[2] if existing else int(index > 0)),
                    )
            database.commit()

    def _append_previously_held_missing(self, database, missing, bookmark):
        previous_hold = bookmark.get("hold") or {}
        for held_id in previous_hold.get("orders") or {}:
            if not database.execute(
                "SELECT 1 FROM records WHERE id = ?", (held_id,),
            ).fetchone():
                missing.append((
                    held_id, json.dumps({
                        self.replication_key: previous_hold["held_at"],
                    }),
                ))

    def get_objects(self):
        queries = self.get_bulk_queries()
        query_hash = hashlib.sha256(json.dumps(queries).encode("utf-8")).hexdigest()
        last_updated_at = self.get_bookmark()
        sync_start = utils.now().replace(microsecond=0)
        bookmark = Context.state.setdefault("bookmarks", {}).setdefault(self.name, {})
        pending = bookmark.get("bulk_operation")
        if pending and (
            pending.get("query_hash") != query_hash
            or pending.get("last_date_window") != self.date_window_size
            or pending.get("window_start") != utils.strftime(last_updated_at)
        ):
            self.clear_bulk_operation_state()
            pending = None

        while last_updated_at < sync_start:
            query_end = (
                utils.strptime_with_tz(pending["window_end"]) if pending else
                min(sync_start, last_updated_at + timedelta(days=self.date_window_size))
            )
            if pending is None:
                pending = {
                    "window_start": utils.strftime(last_updated_at),
                    "window_end": utils.strftime(query_end),
                    "last_date_window": self.date_window_size,
                    "query_hash": query_hash,
                    "operations": {},
                }
                bookmark["bulk_operation"] = pending
                singer.write_state(Context.state)
            with tempfile.TemporaryDirectory() as directory:
                with closing(sqlite3.connect(f"{directory}/fulfillment.sqlite")) as database:
                    database.execute(
                        "CREATE TABLE records (id TEXT PRIMARY KEY, payload TEXT, "
                        "parts INTEGER, late INTEGER)"
                    )
                    self._load_bulk_results(database, queries, pending)
                    # Absent from the first query but present later (e.g. search index lag):
                    # the window start cannot move past them or they would never be fetched.
                    mismatched = [
                        (record_id, utils.strptime_with_tz(
                            json.loads(payload)[self.replication_key]
                        ))
                        for record_id, payload in database.execute(
                            "SELECT id, payload FROM records WHERE late = 1"
                        )
                    ]
                    # Present in the first query but missing from a later one. Skipping is only
                    # safe if the order was updated past the window end (the next window then
                    # covers it); otherwise hold the bookmark just like for late orders.
                    missing = database.execute(
                        "SELECT id, payload FROM records WHERE parts != ? AND late = 0",
                        (len(queries),),
                    ).fetchall()
                    self._append_previously_held_missing(database, missing, bookmark)
                    if missing:
                        mismatched.extend(
                            self.get_unconfirmed_departures(missing, query_end)
                        )
                    for payload, in database.execute(
                        "SELECT payload FROM records WHERE parts = ?", (len(queries),),
                    ):
                        yield self.add_locations_for_move(json.loads(payload))
            bookmark.pop("bulk_operation", None)
            hold, exhausted = self.plan_hold(bookmark, last_updated_at, query_end, mismatched)
            # Recover before touching the hold state so a failed fetch is retried next run.
            yield from self.get_exhausted_records(exhausted)
            if hold:
                bookmark["hold"] = hold
                self.update_bookmark(hold["held_at"])
                return
            bookmark.pop("hold", None)
            self.update_bookmark(utils.strftime(query_end))
            last_updated_at = query_end
            pending = None

    def plan_hold(self, bookmark, last_updated_at, query_end, mismatched):
        """
        Decide what to do with orders the bulk queries returned inconsistently.
        Returns (hold, exhausted): hold is the new bookmark["hold"] (None to advance to
        query_end) and exhausted lists the orders still mismatched after MAX_HOLD_RETRIES
        held runs, which must be fetched by id. Held runs are counted per order, so a new
        mismatch neither inherits nor resets the count of another.
        Orders updated after the held bookmark are emitted again on the next run, so targets
        must upsert on the primary key (at-least-once delivery).
        """
        # An order updated past query_end needs no hold; the next window covers it.
        candidates = [
            (record_id, updated_at) for record_id, updated_at in mismatched
            if updated_at < query_end
        ]
        previous = (bookmark.get("hold") or {}).get("orders") or {}
        runs = {record_id: previous.get(record_id, 0) + 1 for record_id, _ in candidates}
        exhausted = sorted(
            record_id for record_id, count in runs.items() if count > MAX_HOLD_RETRIES
        )
        if exhausted:
            LOGGER.warning(
                "%s fulfillment orders still mismatched between bulk queries after %s "
                "held runs; fetching them by id (first %s ids: %s)",
                len(exhausted), MAX_HOLD_RETRIES, MAX_LOGGED_IDS, exhausted[:MAX_LOGGED_IDS],
            )
        held = [(record_id, updated_at) for record_id, updated_at in candidates
                if record_id not in exhausted]
        if not held:
            return None, exhausted
        LOGGER.warning(
            "%s fulfillment orders were missing from some bulk queries; "
            "holding the bookmark so the next run fetches them again (%s/%s)",
            len(held), max(runs[record_id] for record_id, _ in held), MAX_HOLD_RETRIES,
        )
        hold_at = max(last_updated_at, min(updated_at for _, updated_at in held))
        return {
            "held_at": utils.strftime(hold_at),
            "orders": {record_id: runs[record_id] for record_id, _ in held},
        }, exhausted

    def add_locations_for_move(self, record):
        if "locationsForMove" not in Context.get_unselected_fields(self.name):
            record["locationsForMove"] = self.get_locations_for_move(record["id"])
        return record

    def get_exhausted_records(self, record_ids):
        """Emit complete records for orders the bulk queries could not return consistently."""
        for record_id in record_ids:
            record = self.get_full_record(record_id)
            if record is None:
                LOGGER.warning("Fulfillment order %s no longer exists; skipping", record_id)
                continue
            yield self.add_locations_for_move(record)

    @staticmethod
    def _connection_selection(field):
        """Return the node selection of a connection field, or None for other fields."""
        if field.name.value == "locationsForMove" or not field.selection_set:
            return None
        for child in field.selection_set.selections:
            if child.name.value == "nodes":
                return child.selection_set
            if child.name.value == "edges":
                return child.selection_set.selections[0].selection_set
        return None

    def _plain_fields(self, selections):
        fields = [
            field for field in selections
            if field.name.value != "locationsForMove" and self._connection_selection(field) is None
        ]
        printed = [print_ast(field) for field in fields]
        return " ".join(printed if "id" in printed else ["id", *printed])

    def get_full_record(self, record_id):
        """
        Fetch one fulfillment order directly by id, without bulk operations or the search
        index, with every selected connection fully paginated. Returns None if deleted.
        """
        document = parse(self.remove_fields_from_query(Context.get_unselected_fields(self.name)))
        selections = (
            document.definitions[0].selection_set.selections[0]
            .selection_set.selections[0].selection_set.selections[0].selection_set.selections
        )
        query = (
            "query fulfillmentOrderById($id: ID!) { node(id: $id) { "
            f"... on FulfillmentOrder {{ {self._plain_fields(selections)} }} }} }}"
        )
        record = self.bulk_request(query, {"id": record_id}).get("node")
        if record:
            self._fill_connections(record, "FulfillmentOrder", selections)
        return record

    def _fill_connections(self, node, type_name, selections):
        for field in selections:
            node_selection = self._connection_selection(field)
            if node_selection is None:
                continue
            name = field.name.value
            items = self._fetch_connection(node["id"], type_name, name, node_selection)
            for item in items:
                self._fill_connections(item, NESTED_TYPES.get(name), node_selection.selections)
            node[name] = items

    def _fetch_connection(self, parent_id, parent_type, name, node_selection):
        query = (
            "query fulfillmentConnection($id: ID!, $after: String) { node(id: $id) { "
            f"... on {parent_type} {{ {name}(first: {FULL_RECORD_PAGE_SIZE}, after: $after) {{ "
            f"nodes {{ {self._plain_fields(node_selection.selections)} }} "
            "pageInfo { hasNextPage endCursor } } } } }"
        )
        params = {"id": parent_id}
        items = []
        while True:
            connection = ((self.bulk_request(query, params).get("node") or {}).get(name))
            if connection is None:
                raise ShopifyAPIError(f"Fulfillment {name} not found for {parent_id}")
            items.extend(connection["nodes"])
            page = connection["pageInfo"]
            if not page["hasNextPage"]:
                return items
            cursor = page.get("endCursor")
            if not cursor or cursor == params.get("after"):
                raise ShopifyAPIError(f"Missing or repeated {name} cursor for {parent_id}")
            params["after"] = cursor

    def get_locations_for_move(self, fulfillment_order_id):
        """Fetch the non-Node connection without an expensive nested selection."""
        query = """
            query fulfillmentMoveLocations($id: ID!, $first: Int!, $after: String) {
                fulfillmentOrder(id: $id) {
                    locationsForMove(first: $first, after: $after) {
                        nodes {
                            message movable location { id }
                            unavailableLineItemsCount { count precision }
                            availableLineItemsCount { count precision }
                        }
                        pageInfo { hasNextPage endCursor }
                    }
                }
            }
        """
        params = {"id": fulfillment_order_id, "first": min(self.results_per_page, 30)}
        locations = []
        while True:
            response = self.bulk_request(query, params)
            parent = response.get("fulfillmentOrder")
            if not parent:
                raise ShopifyAPIError(f"Fulfillment order not found: {fulfillment_order_id}")
            connection = parent["locationsForMove"]
            for location in connection["nodes"]:
                for field in ("availableLineItems", "unavailableLineItems"):
                    location[field] = self.get_location_line_items(
                        fulfillment_order_id, location["location"]["id"], field,
                    )
                locations.append(location)
            page = connection["pageInfo"]
            if not page["hasNextPage"]:
                return locations
            cursor = page.get("endCursor")
            if not cursor or cursor == params.get("after"):
                raise ShopifyAPIError("Missing or repeated fulfillment location cursor")
            params["after"] = cursor

    def get_location_line_items(self, fulfillment_order_id, location_id, field):
        query = """
            query fulfillmentMoveLineItems($id: ID!, $locationIds: [ID!], $after: String) {
                fulfillmentOrder(id: $id) {
                    locationsForMove(first: 1, locationIds: $locationIds) {
                        nodes {
                            %s(first: 250, after: $after) {
                                nodes { id }
                                pageInfo { hasNextPage endCursor }
                            }
                        }
                    }
                }
            }
        """ % field
        params = {"id": fulfillment_order_id, "locationIds": [location_id]}
        records = []
        while True:
            response = self.bulk_request(query, params)
            parent = response.get("fulfillmentOrder") or {}
            locations = parent.get("locationsForMove", {}).get("nodes", [])
            if not locations:
                raise ShopifyAPIError(f"Fulfillment move location not found: {location_id}")
            connection = locations[0][field]
            records.extend(connection["nodes"])
            page = connection["pageInfo"]
            if not page["hasNextPage"]:
                return records
            cursor = page.get("endCursor")
            if not cursor or cursor == params.get("after"):
                raise ShopifyAPIError("Missing or repeated fulfillment location line-item cursor")
            params["after"] = cursor

    def get_query(self):
        """
        Returns the selection template used to construct fulfillment bulk queries.
        Returns:
            str: GraphQL query string.
        """
        return """
            query fulfillmentOrders($first: Int!, $after: String, $query: String, $merchant_request_after: String, $locations_move_after: String, $fulfillments_after: String) {
                fulfillmentOrders(first: $first, after: $after, query: $query, includeClosed: true, sortKey: UPDATED_AT) {
                    edges {
                        node {
                            id
                            orderId
                            updatedAt
                            supportedActions {
                                action
                                externalUrl
                            }
                            status
                            requestStatus
                            orderProcessedAt
                            orderName
                            channelId
                            fulfillAt
                            fulfillBy
                            createdAt
                            destination {
                                address1
                                address2
                                city
                                countryCode
                                company
                                email
                                firstName
                                id
                                lastName
                                province
                                phone
                                zip
                                location {
                                    id
                                }
                            }
                            fulfillmentHolds {
                                displayReason
                                handle
                                heldByRequestingApp
                                id
                                reason
                                reasonNotes
                            }
                            internationalDuties {
                                incoterm
                            }
                            deliveryMethod {
                                id
                                maxDeliveryDateTime
                                methodType
                                minDeliveryDateTime
                                presentedName
                                serviceCode
                                sourceReference
                                brandedPromise {
                                    handle
                                    name
                                }
                                additionalInformation {
                                    instructions
                                    phone
                                }
                            }
                            assignedLocation {
                                address1
                                address2
                                city
                                countryCode
                                name
                                phone
                                province
                                zip
                                location {
                                    id
                                }
                            }
                            merchantRequests(first: 3, after: $merchant_request_after) {
                                edges {
                                    node {
                                        id
                                        kind
                                        message
                                        requestOptions
                                        responseData
                                        sentAt
                                        fulfillmentOrder {
                                            id
                                        }
                                    }
                                }
                                pageInfo {
                                    endCursor
                                    hasNextPage
                                }
                            }
                            locationsForMove(first: 3, after: $locations_move_after) {
                                edges {
                                    node {
                                        message
                                        movable
                                        location {
                                            id
                                        }
                                        unavailableLineItemsCount {
                                            count
                                            precision
                                        }
                                        availableLineItemsCount {
                                            count
                                            precision
                                        }
                                        availableLineItems(first: 250) {
                                            nodes {
                                                id
                                            }
                                        }
                                        unavailableLineItems(first:250) {
                                            nodes {
                                                id
                                            }
                                        }
                                    }
                                }
                                pageInfo {
                                    endCursor
                                    hasNextPage
                                }
                            }
                            fulfillmentOrdersForMerge(first: 250) {
                                nodes {
                                    id
                                }
                            }
                            fulfillments(first: 3, after: $fulfillments_after) {
                                edges {
                                    node {
                                        createdAt
                                        deliveredAt
                                        displayStatus
                                        estimatedDeliveryAt
                                        id
                                        inTransitAt
                                        name
                                        requiresShipping
                                        status
                                        totalQuantity
                                        updatedAt
                                        originAddress {
                                            address1
                                            address2
                                            city
                                            countryCode
                                            provinceCode
                                            zip
                                        }
                                        trackingInfo {
                                            company
                                            number
                                            url
                                        }
                                        service {
                                            id
                                        }
                                        location {
                                            id
                                        }
                                        fulfillmentOrders(first: 250) {
                                            nodes {
                                                id
                                            }
                                        }
                                        fulfillmentLineItems(first: 3) {
                                            pageInfo {
                                                    hasNextPage
                                                    endCursor
                                                }
                                            nodes {
                                                id
                                                quantity
                                                originalTotalSet {
                                                    presentmentMoney {
                                                        amount
                                                        currencyCode
                                                    }
                                                    shopMoney {
                                                        amount
                                                        currencyCode
                                                    }
                                                }
                                                discountedTotalSet {
                                                    presentmentMoney {
                                                        amount
                                                        currencyCode
                                                    }
                                                    shopMoney {
                                                        currencyCode
                                                        amount
                                                    }
                                                }
                                                lineItem {
                                                    id
                                                }
                                            }
                                        }
                                        legacyResourceId
                                        order {
                                            id
                                        }
                                        events(first: 250) {
                                            nodes {
                                                id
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
                    }
                    pageInfo {
                        endCursor
                        hasNextPage
                    }
                }
            }                
        """


Context.stream_objects["fulfillment_orders"] = FulfillmentOrders
