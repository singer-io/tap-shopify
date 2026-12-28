from unittest import mock

import pyactiveresource
import tap_shopify
import unittest

# Mock args
class Args():
    def __init__(self):
        self.discover = True
        self.catalog = False
        self.config = {'api_key': 'test', 'shop': 'shop'}
        self.state = False
        self.dev = False

def resource_not_found_raiser():
    raise pyactiveresource.connection.ResourceNotFound

def unauthorized_access_raiser():
    raise pyactiveresource.connection.UnauthorizedAccess

def connection_error_raiser():
    raise pyactiveresource.connection.ConnectionError

class TestInitializeShopifyClient(unittest.TestCase):
    @mock.patch("tap_shopify.shopify.Shop.current")
    @mock.patch("tap_shopify.shopify.Shop.set_timeout")
    @mock.patch("tap_shopify.shopify.ShopifyResource.activate_session")
    @mock.patch("tap_shopify.shopify.Session")
    def test_initial_session_uses_2026_10(
            self, mocked_session, mocked_activate, mocked_timeout, mocked_shop):
        for credentials, expected_token in [
                ({"api_key": "legacy"}, "legacy"),
                ({"access_token": "oauth", "api_key": "legacy"}, "oauth")]:
            with self.subTest(credentials=list(credentials)):
                mocked_session.reset_mock()
                mocked_activate.reset_mock()
                mocked_timeout.reset_mock()
                with mock.patch.object(
                        tap_shopify.Context, "config",
                        {"shop": "test", "request_timeout": 60, **credentials}):
                    result = tap_shopify.initialize_shopify_client()
                mocked_session.assert_called_once_with("test", "2026-10", expected_token)
                mocked_activate.assert_called_once_with(mocked_session.return_value)
                mocked_timeout.assert_called_once_with(60)
                self.assertEqual(result, mocked_shop.return_value.attributes)

@mock.patch('tap_shopify.utils.parse_args')
@mock.patch('tap_shopify.discover', side_effect=tap_shopify.discover)
@mock.patch("builtins.print")
@mock.patch("tap_shopify.has_read_users_access")
class TestTokenInDiscoverMode(unittest.TestCase):

    @mock.patch('tap_shopify.initialize_shopify_client', side_effect=resource_not_found_raiser)
    def test_resource_not_found(self, mocked_client, mocked_access, mocked_print, mocked_discover, mocked_args):
        '''
            Verify exception is raised for ResourceNotFound with proper error message and
            test that discover mode is called 
        '''
        mocked_access.return_value = True
        mocked_args.return_value = Args()
        try:
            tap_shopify.main()
        except tap_shopify.ShopifyError as e:
            self.assertEqual(str(e), 'ResourceNotFound\nEnsure shop is entered correctly')
            self.assertEqual(mocked_discover.call_count, 1)
            self.assertEqual(mocked_client.call_count, 1)
            self.assertEqual(mocked_print.call_count, 0)

    @mock.patch('tap_shopify.initialize_shopify_client', side_effect=unauthorized_access_raiser)
    def test_unauthorized_access(self, mocked_client, mocked_access, mocked_print, mocked_discover, mocked_args):
        '''
            Verify exception is raised for UnauthorizedAccess with proper error message and
            test that discover mode is called 
        '''
        mocked_access.return_value = True
        mocked_args.return_value = Args()
        try:
            tap_shopify.main()
        except tap_shopify.ShopifyError as e:
            self.assertEqual(str(e), 'UnauthorizedAccess\nInvalid access token - Re-authorize the connection')
            self.assertEqual(mocked_discover.call_count, 1)
            self.assertEqual(mocked_client.call_count, 1)
            self.assertEqual(mocked_print.call_count, 0)

    @mock.patch('tap_shopify.initialize_shopify_client', side_effect=connection_error_raiser)
    def test_connection_error(self, mocked_client, mocked_access, mocked_print, mocked_discover, mocked_args):
        '''
            Verify exception is raised for ConnectionError with proper error message and
            test that discover mode is called 
        '''
        mocked_access.return_value = True
        mocked_args.return_value = Args()
        try:
            tap_shopify.main()
        except tap_shopify.ShopifyError as e:
            self.assertEqual(str(e), 'ConnectionError\n')
            self.assertEqual(mocked_discover.call_count, 1)
            self.assertEqual(mocked_client.call_count, 1)
            self.assertEqual(mocked_print.call_count, 0)

    @mock.patch('tap_shopify.initialize_shopify_client')
    def test_no_error(self, mocked_client, mocked_access, mocked_print, mocked_discover, mocked_args):
        '''
            Verify that if no error during discover then print should be called once for
            writing catalog
        '''
        mocked_access.return_value = True
        mocked_args.return_value = Args()
        tap_shopify.main()
        self.assertEqual(mocked_discover.call_count, 1)
        self.assertEqual(mocked_client.call_count, 1)
        self.assertEqual(mocked_print.call_count, 1)
