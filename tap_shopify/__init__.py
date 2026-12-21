#!/usr/bin/env python3
import os
import datetime
import json
import time
import math
import copy
import urllib.error

import pyactiveresource
import shopify
import singer
from singer import utils
from singer import metadata
from singer import Transformer
from tap_shopify.context import Context
from tap_shopify.client import ShopifyClient, SHOPIFY_API_VERSION
from tap_shopify.exceptions import ShopifyError, ShopifyAPIError, ShopifyUnauthorizedError
from tap_shopify.streams.base import shopify_error_handling, get_request_timeout

REQUIRED_CONFIG_KEYS = ["shop"]
LOGGER = singer.get_logger()
SDC_KEYS = {'id': 'integer', 'name': 'string', 'myshopify_domain': 'string'}
UNSUPPORTED_FIELDS = {"author"}

@shopify_error_handling
def initialize_shopify_client():
    api_key = Context.config.get('access_token') or Context.config.get('api_key')
    shop = Context.config['shop']
    session = shopify.Session(shop, SHOPIFY_API_VERSION, api_key)
    shopify.ShopifyResource.activate_session(session)

    # set request timeout
    shopify.Shop.set_timeout(get_request_timeout())

    # Shop.current() makes a call for shop details with provided shop and api_key
    try:
        return shopify.Shop.current().attributes
    except pyactiveresource.connection.UnauthorizedAccess as exc:
        raise ShopifyUnauthorizedError(exc, "Invalid access token") from exc

# Add helper
@shopify_error_handling
def fetch_app_scopes():
    query = """
    query {
      currentAppInstallation {
        accessScopes {
          handle
        }
      }
    }
    """
    try:
        # pylint: disable=unexpected-keyword-arg
        # execute() is monkey-patched in base.py (execute_gql) to accept timeout
        data = json.loads(shopify.GraphQL().execute(query, timeout=get_request_timeout()))
    except urllib.error.HTTPError as http_error:
        # Extract X-Request-ID from the error response headers
        request_id = http_error.headers.get("X-Request-ID")
        error_body = http_error.read().decode("utf-8") if http_error.fp else None
        error_message = (
            f"{http_error.reason} - {error_body}"
            if error_body
            else http_error.reason
        )
        if http_error.code == 401:
            raise ShopifyUnauthorizedError(http_error,
                f"Unauthorized access - token may have expired with status {http_error.code} "
                f"and X-Request-ID '{request_id or 'N/A'}', Reason: {error_message}."
            ) from http_error
        raise ShopifyError(http_error,
            f"GraphQL request failed while fetching app scopes with status {http_error.code} "
            f"and X-Request-ID '{request_id or 'N/A'}', Reason: {error_message}."
        ) from http_error
    return {s["handle"] for s in data["data"]["currentAppInstallation"]["accessScopes"]}

def has_read_users_access():
    # If the app does not have the 'read_users' scope, return False
    if 'read_users' not in fetch_app_scopes():
        LOGGER.warning(
            "Skipping '%s' field: 'read_users' scope is not granted for public apps.",
            ", ".join(UNSUPPORTED_FIELDS)
        )
        return False
    return True

def get_abs_path(path):
    return os.path.join(os.path.dirname(os.path.realpath(__file__)), path)

# Load schemas from schemas folder
def load_schemas():
    schemas = {}

    # This schema represents many of the currency values as JSON schema
    # 'number's, which may result in lost precision.
    for filename in sorted(os.listdir(get_abs_path('schemas'))):
        path = get_abs_path('schemas') + '/' + filename
        schema_name = filename.replace('.json', '')
        with open(path, encoding='UTF-8') as file:
            schemas[schema_name] = json.load(file)

    return schemas


def get_discovery_metadata(stream, schema):
    mdata = metadata.new()
    mdata = metadata.write(mdata, (), 'table-key-properties', stream.key_properties)
    mdata = metadata.write(mdata, (), 'forced-replication-method', stream.replication_method)

    if stream.replication_key:
        mdata = metadata.write(mdata, (), 'valid-replication-keys', [stream.replication_key])

    for field_name in schema['properties'].keys():
        if field_name in stream.key_properties or field_name == stream.replication_key \
            or field_name in stream.automatic_keys:
            mdata = metadata.write(mdata, ('properties', field_name), 'inclusion', 'automatic')
        elif field_name in UNSUPPORTED_FIELDS and not has_read_users_access():
            mdata = metadata.write(mdata, ('properties', field_name), 'inclusion', 'unsupported')
        else:
            mdata = metadata.write(mdata, ('properties', field_name), 'inclusion', 'available')

    return metadata.to_list(mdata)

def add_synthetic_key_to_schema(schema):
    for k in SDC_KEYS:
        schema['properties']['_sdc_shop_' + k] = {'type': ["null", SDC_KEYS[k]]}
    return schema

def discover():
    initialize_shopify_client() # Checking token in discover mode

    raw_schemas = load_schemas()
    streams = []
    user_agent = Context.config.get("user_agent")

    for schema_name, schema in raw_schemas.items():
        if schema_name not in Context.stream_objects:
            continue

        stream = Context.stream_objects[schema_name]()
        catalog_schema = add_synthetic_key_to_schema(schema)

        # For metafield streams, remove 'integer' and 'object' from the value field's
        # type array to avoid SQL type conflicts in targets
        if user_agent and schema_name.startswith('metafields_'):
            value_prop = catalog_schema.get('properties', {}).get('value', {})
            if isinstance(value_prop.get('type'), list):
                value_prop['type'] = [t for t in value_prop['type']
                                      if t not in ('integer', 'object')]
            if 'properties' in value_prop and value_prop['properties'] == {}:
                del value_prop['properties']

        # create and add catalog entry
        catalog_entry = {
            'stream': schema_name,
            'tap_stream_id': schema_name,
            'schema': catalog_schema,
            'metadata': get_discovery_metadata(stream, schema),
            'key_properties': stream.key_properties,
            'replication_key': stream.replication_key,
            'replication_method': stream.replication_method
        }
        streams.append(catalog_entry)

    return {'streams': streams}

def shuffle_streams(stream_name):
    '''
    Takes the name of the first stream to sync and reshuffles the order
    of the list to put it at the top
    '''
    matching_index = 0
    for i, catalog_entry in enumerate(Context.catalog["streams"]):
        if catalog_entry["tap_stream_id"] == stream_name:
            matching_index = i
    top_half = Context.catalog["streams"][matching_index:]
    bottom_half = Context.catalog["streams"][:matching_index]
    Context.catalog["streams"] = top_half + bottom_half

def order_bulk_streams():
    """Place fulfillment after orders without changing other streams' relative order."""
    streams = Context.catalog["streams"]
    positions = {entry["tap_stream_id"]: index for index, entry in enumerate(streams)}
    orders_index = positions.get("orders")
    fulfillment_index = positions.get("fulfillment_orders")
    if (orders_index is not None and fulfillment_index is not None
            and fulfillment_index < orders_index):
        fulfillment = streams.pop(fulfillment_index)
        streams.insert(orders_index, fulfillment)


def _is_fulfillment_scope_error(error):
    current = error
    while current is not None:
        message = str(current).lower().replace("_", " ")
        if "access denied" in message:
            return True
        current = current.__cause__
    return False


# pylint: disable=too-many-locals
def sync():
    shop_attributes = initialize_shopify_client()
    sdc_fields = {"_sdc_shop_" + x: shop_attributes[x] for x in SDC_KEYS}
    require_reauth = False

    order_bulk_streams()

    # If there is a currently syncing stream bookmark, shuffle the
    # stream order so it gets sync'd first
    currently_sync_stream_name = Context.state.get('bookmarks', {}).get('currently_sync_stream')
    if currently_sync_stream_name:
        shuffle_streams(currently_sync_stream_name)

    # Emit all schemas first so we have them for child streams
    for stream in Context.catalog["streams"]:
        if Context.is_selected(stream["tap_stream_id"]):
            singer.write_schema(stream["tap_stream_id"],
                                stream["schema"],
                                stream["key_properties"],
                                bookmark_properties=stream["replication_key"])
            Context.counts[stream["tap_stream_id"]] = 0

    # Loop over streams in catalog
    for catalog_entry in Context.catalog['streams']:
        stream_id = catalog_entry['tap_stream_id']
        stream = Context.stream_objects[stream_id]()

        if not Context.is_selected(stream_id):
            LOGGER.info('Skipping stream: %s', stream_id)
            continue

        LOGGER.info('Syncing stream: %s', stream_id)

        if not Context.state.get('bookmarks'):
            Context.state['bookmarks'] = {}
        Context.state['bookmarks']['currently_sync_stream'] = stream_id
        singer.write_state(Context.state)

        try:
            # some fields have epoch-time as date, hence transform into UTC date
            with Transformer(singer.UNIX_SECONDS_INTEGER_DATETIME_PARSING) as transformer:
                for rec in stream.sync():
                    extraction_time = singer.utils.now()
                    record_schema = catalog_entry['schema']
                    record_metadata = metadata.to_map(catalog_entry['metadata'])
                    rec = transformer.transform({**rec, **sdc_fields},
                                                record_schema,
                                                record_metadata)
                    singer.write_record(stream_id,
                                        rec,
                                        time_extracted=extraction_time)
                    Context.counts[stream_id] += 1
        except ShopifyAPIError as e:
            if stream_id == 'fulfillment_orders' and _is_fulfillment_scope_error(e):
                require_reauth = True
                continue
            raise e

        Context.state['bookmarks'].pop('currently_sync_stream')
        singer.write_state(Context.state)

    LOGGER.info('----------------------')
    for stream_id, stream_count in Context.counts.items():
        LOGGER.info('%s: %d', stream_id, stream_count)
    LOGGER.info('----------------------')

    if require_reauth:
        raise ShopifyAPIError("Required scopes are missing for the `fulfillment_orders` stream. " \
            "Please re-authorize the connection to sync this stream.")

@utils.handle_top_exception(LOGGER)
def main():
    try:
        # Parse command line arguments
        args = utils.parse_args(REQUIRED_CONFIG_KEYS)

        Context.config = args.config
        Context.state = args.state

        if 'client_id' in Context.config:
            # Initialize the ShopifyClient for token management (client credentials mode)
            Context.client = ShopifyClient(
                config_path=args.config_path,
                config=Context.config
            )
            Context.config['access_token'] = Context.client.access_token

        # If discover flag was passed, run discovery mode and dump output to stdout
        if args.discover:
            catalog = discover()
            print(json.dumps(catalog, indent=2))
        # Otherwise run in sync mode
        else:
            Context.tap_start = utils.now()
            if args.catalog:
                Context.catalog = args.catalog.to_dict()
            else:
                Context.catalog = discover()

            sync()

            today = datetime.datetime.now(datetime.timezone.utc)

            # Get the last triggered date from state
            last_triggered_raw = Context.state.get('last_exception_triggered')
            last_triggered_date = utils.strptime_with_tz(last_triggered_raw) if last_triggered_raw else None

            # Default to more than 7 days ago if never set
            if not last_triggered_date or (today - last_triggered_date > datetime.timedelta(days=7)):
                # Update state
                iso_today = today.strftime('%Y-%m-%dT%H:%M:%SZ')
                Context.state['last_exception_triggered'] = iso_today
                singer.write_state(Context.state)

                # Raise exception to trigger Stitch notification
                raise Exception(
                    "Version 3 of this integration has been available as of 2025-03-29. "
                    "Stitch does not guarantee support for deprecated integrations. "
                    "Please upgrade to version 3 to ensure continued support."
                )
    except pyactiveresource.connection.ResourceNotFound as exc:
        raise ShopifyError(exc, 'Ensure shop is entered correctly') from exc
    except pyactiveresource.connection.UnauthorizedAccess as exc:
        raise ShopifyError(exc, 'Invalid access token - Re-authorize the connection') \
            from exc
    except pyactiveresource.connection.ConnectionError as exc:
        msg = ''
        try:
            body_json = exc.response.body.decode()
            body = json.loads(body_json)
            msg = body.get('errors')
        finally:
            raise ShopifyError(exc, msg) from exc
    except ShopifyUnauthorizedError as error:
        raise error
    except ShopifyError as error:
        raise error
    except ShopifyAPIError as error:
        raise error
    except Exception as exc:
        raise exc

if __name__ == "__main__":
    main()
