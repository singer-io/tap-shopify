import json
import unittest
from pathlib import Path

import singer
from graphql import FieldNode, parse

from tap_shopify.streams.orders import Orders

SCHEMA_PATH = Path("tap_shopify/schemas/orders.json")

VISIT_FIELDS = {
    "landingPage",
    "landingPageHtml",
    "referrerUrl",
    "referralCode",
    "source",
    "sourceType",
    "sourceDescription",
    "occurredAt",
    "utmParameters",
}
UTM_FIELDS = {"campaign", "content", "medium", "source", "term"}


def _reject_duplicate_keys(pairs):
    keys = [key for key, _ in pairs]
    duplicates = {key for key in keys if keys.count(key) > 1}
    if duplicates:
        raise ValueError(f"Duplicate keys in schema: {duplicates}")
    return dict(pairs)


def _field_names(selection_set):
    return {
        sel.name.value for sel in selection_set.selections if isinstance(sel, FieldNode)
    }


def _find_field(selection_set, name):
    for sel in selection_set.selections:
        if isinstance(sel, FieldNode) and sel.name.value == name:
            return sel
    raise AssertionError(f"Field '{name}' not found in query")


def _order_node_selection():
    ast = parse(Orders().get_query())
    selection = ast.definitions[0].selection_set
    for name in ("orders", "edges", "node"):
        selection = _find_field(selection, name).selection_set
    return selection


class TestOrdersQueryFields(unittest.TestCase):
    def setUp(self):
        self.node = _order_node_selection()

    def test_query_requests_first_and_last_visit(self):
        journey = _find_field(self.node, "customerJourneySummary").selection_set
        self.assertTrue({"firstVisit", "lastVisit"} <= _field_names(journey))

    def test_query_requests_all_visit_fields(self):
        journey = _find_field(self.node, "customerJourneySummary").selection_set
        for visit_name in ("firstVisit", "lastVisit"):
            with self.subTest(visit=visit_name):
                visit = _find_field(journey, visit_name).selection_set
                self.assertEqual(_field_names(visit), VISIT_FIELDS)

    def test_query_requests_utm_parameters_on_each_visit(self):
        journey = _find_field(self.node, "customerJourneySummary").selection_set
        for visit_name in ("firstVisit", "lastVisit"):
            with self.subTest(visit=visit_name):
                visit = _find_field(journey, visit_name).selection_set
                utm = _find_field(visit, "utmParameters").selection_set
                self.assertEqual(_field_names(utm), UTM_FIELDS)

    def test_query_does_not_request_utm_parameters_on_journey_summary(self):
        journey = _find_field(self.node, "customerJourneySummary").selection_set
        self.assertNotIn("utmParameters", _field_names(journey))

    def test_query_requests_fulfillment_display_status(self):
        fulfillments = _find_field(self.node, "fulfillments").selection_set
        names = _field_names(fulfillments)
        self.assertIn("displayStatus", names)
        self.assertIn("status", names)


class TestOrdersSchemaFields(unittest.TestCase):
    def setUp(self):
        self.schema = json.loads(
            SCHEMA_PATH.read_text(), object_pairs_hook=_reject_duplicate_keys
        )
        self.journey = self.schema["properties"]["customerJourneySummary"]
        self.fulfillment = self.schema["properties"]["fulfillments"]["items"]

    def test_schema_has_no_duplicate_keys(self):
        # Loading in setUp raises on duplicates; this documents the guarantee.
        self.assertIn("fulfillments", self.schema["properties"])

    def test_journey_summary_only_has_visits(self):
        self.assertEqual(
            set(self.journey["properties"]), {"firstVisit", "lastVisit"}
        )

    def test_visit_schema_shape(self):
        for visit_name in ("firstVisit", "lastVisit"):
            with self.subTest(visit=visit_name):
                visit = self.journey["properties"][visit_name]
                self.assertEqual(visit["type"], ["null", "object"])
                self.assertEqual(set(visit["properties"]), VISIT_FIELDS)

                occurred_at = visit["properties"]["occurredAt"]
                self.assertEqual(occurred_at["format"], "date-time")

                for field in VISIT_FIELDS - {"occurredAt", "utmParameters"}:
                    self.assertEqual(
                        visit["properties"][field]["type"], ["null", "string"]
                    )

                utm = visit["properties"]["utmParameters"]
                self.assertEqual(utm["type"], ["null", "object"])
                self.assertEqual(set(utm["properties"]), UTM_FIELDS)

    def test_first_and_last_visit_schemas_match(self):
        props = self.journey["properties"]
        self.assertEqual(props["firstVisit"], props["lastVisit"])

    def test_fulfillment_display_status_is_nullable_string(self):
        self.assertEqual(
            self.fulfillment["properties"]["displayStatus"]["type"],
            ["null", "string"],
        )


class TestOrdersRecordTransform(unittest.TestCase):
    def setUp(self):
        self.schema = json.loads(SCHEMA_PATH.read_text())

    def _transform(self, record):
        return singer.Transformer().transform(record, self.schema)

    def test_landing_page_query_string_is_unchanged(self):
        landing_page = (
            "https://shop.example.com/products/a?utm_source=google&utm_medium=cpc"
            "&gclid=GCLID123&gbraid=GBRAID456&wbraid=WBRAID789"
        )
        record = {
            "id": "gid://shopify/Order/1",
            "customerJourneySummary": {
                "firstVisit": {
                    "landingPage": landing_page,
                    "occurredAt": "2026-12-01T10:00:00Z",
                    "utmParameters": {"source": "google", "medium": "cpc"},
                },
                "lastVisit": {"landingPage": landing_page},
            },
        }
        result = self._transform(record)["customerJourneySummary"]

        self.assertEqual(result["firstVisit"]["landingPage"], landing_page)
        self.assertEqual(result["lastVisit"]["landingPage"], landing_page)
        self.assertEqual(result["firstVisit"]["utmParameters"]["source"], "google")
        self.assertEqual(result["firstVisit"]["utmParameters"]["medium"], "cpc")

    def test_null_visits_are_accepted(self):
        record = {
            "id": "gid://shopify/Order/2",
            "customerJourneySummary": {"firstVisit": None, "lastVisit": None},
        }
        result = self._transform(record)["customerJourneySummary"]
        self.assertIsNone(result["firstVisit"])
        self.assertIsNone(result["lastVisit"])

    def test_fulfillment_display_status_is_kept(self):
        record = {
            "id": "gid://shopify/Order/3",
            "fulfillments": [
                {
                    "id": "gid://shopify/Fulfillment/1",
                    "status": "SUCCESS",
                    "displayStatus": "OUT_FOR_DELIVERY",
                },
                {"id": "gid://shopify/Fulfillment/2", "displayStatus": None},
            ],
        }
        fulfillments = self._transform(record)["fulfillments"]
        self.assertEqual(fulfillments[0]["displayStatus"], "OUT_FOR_DELIVERY")
        self.assertIsNone(fulfillments[1]["displayStatus"])
