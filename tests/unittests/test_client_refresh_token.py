import json
import os
import tempfile
import unittest
from unittest.mock import patch, MagicMock

import requests

from tap_shopify.client import ShopifyClient, needs_client, uses_refresh_token
from tap_shopify.exceptions import ShopifyError


def _resp(status=200, body=None, text=""):
    return MagicMock(status_code=status, json=MagicMock(return_value=body or {}), text=text)


class TestModeSelection(unittest.TestCase):
    def test_refresh_token_needs_client(self):
        cfg = {"shop": "s", "client_id": "c", "client_secret": "x", "api_key": "t", "refresh_token": "r"}
        self.assertTrue(uses_refresh_token(cfg))
        self.assertTrue(needs_client(cfg))

    def test_byoa_client_credentials_needs_client(self):
        self.assertTrue(needs_client({"shop": "s", "client_id": "c", "client_secret": "x"}))
        self.assertTrue(needs_client({"shop": "s", "client_id": "c", "client_secret": "x", "access_token": "t"}))

    def test_unmigrated_oauth_with_injected_client_id_stays_static(self):
        """client_id/secret are injected for every OAuth connection; without a
        refresh_token the stored api_key must be used as-is."""
        self.assertFalse(needs_client({"shop": "s", "client_id": "c", "client_secret": "x", "api_key": "t"}))

    def test_plain_static_token(self):
        self.assertFalse(needs_client({"shop": "s", "api_key": "t"}))


class TestRefreshTokenGrant(unittest.TestCase):
    def setUp(self):
        self.cfg = {"shop": "test-shop", "client_id": "cid", "client_secret": "sec",
                    "api_key": "old_access", "refresh_token": "old_refresh",
                    "start_date": "2025-01-01T00:00:00Z"}
        tmp = tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False)
        json.dump(self.cfg, tmp)
        tmp.close()
        os.chmod(tmp.name, 0o640)
        self.path = tmp.name

    def tearDown(self):
        os.unlink(self.path)

    def _saved(self):
        with open(self.path, encoding="utf-8") as f:
            return json.load(f)

    @patch("tap_shopify.client.requests.post")
    def test_init_always_refreshes_and_persists_rotated_pair(self, mock_post):
        mock_post.return_value = _resp(200, {"access_token": "new_access", "refresh_token": "new_refresh",
                                             "expires_in": 3599, "refresh_token_expires_in": 7775999})
        client = ShopifyClient(self.path, self.cfg)

        mock_post.assert_called_once()
        args, kwargs = mock_post.call_args
        self.assertEqual(args[0], "https://test-shop.myshopify.com/admin/oauth/access_token")
        self.assertEqual(kwargs["data"], {"client_id": "cid", "client_secret": "sec",
                                          "grant_type": "refresh_token", "refresh_token": "old_refresh"})
        self.assertEqual(client.access_token, "new_access")
        self.assertEqual(self.cfg["access_token"], "new_access")
        self.assertEqual(self.cfg["refresh_token"], "new_refresh")

        saved = self._saved()
        self.assertEqual(saved["api_key"], "new_access")
        self.assertEqual(saved["refresh_token"], "new_refresh")
        self.assertNotIn("access_token", saved)        # OAuth connections persist under api_key
        self.assertEqual(saved["start_date"], "2025-01-01T00:00:00Z")  # other keys preserved
        self.assertEqual(os.stat(self.path).st_mode & 0o777, 0o640)    # file mode preserved

    @patch("tap_shopify.client.requests.post")
    def test_byoa_style_config_persists_under_access_token(self, mock_post):
        cfg = {"shop": "s", "client_id": "c", "client_secret": "x", "refresh_token": "r"}
        with open(self.path, "w", encoding="utf-8") as f:
            json.dump(cfg, f)
        mock_post.return_value = _resp(200, {"access_token": "a2", "refresh_token": "r2"})
        ShopifyClient(self.path, cfg)
        saved = self._saved()
        self.assertEqual((saved["access_token"], saved["refresh_token"]), ("a2", "r2"))

    @patch("tap_shopify.client.requests.post")
    def test_401_refresh_uses_latest_rotated_token(self, mock_post):
        mock_post.side_effect = [
            _resp(200, {"access_token": "a1", "refresh_token": "r1"}),
            _resp(200, {"access_token": "a2", "refresh_token": "r2"}),
        ]
        client = ShopifyClient(self.path, self.cfg)
        client.refresh_token()
        self.assertEqual(mock_post.call_args_list[1].kwargs["data"]["refresh_token"], "r1")
        self.assertEqual(self._saved()["refresh_token"], "r2")

    @patch("tap_shopify.client.requests.post")
    def test_missing_refresh_token_in_response_raises_and_keeps_old_pair(self, mock_post):
        mock_post.return_value = _resp(200, {"access_token": "a1"})
        with self.assertRaises(ShopifyError):
            ShopifyClient(self.path, self.cfg)
        self.assertEqual(self._saved()["refresh_token"], "old_refresh")

    @patch("tap_shopify.client.requests.post")
    def test_invalid_grant_is_final_and_asks_for_reauth(self, mock_post):
        mock_post.return_value = _resp(401, {"error": "invalid_grant",
                                             "error_description": "This request requires an active refresh_token."})
        with self.assertRaises(ShopifyError) as ctx:
            ShopifyClient(self.path, self.cfg)
        self.assertIn("re-authorized", str(ctx.exception))
        self.assertEqual(mock_post.call_count, 1)       # no retry
        self.assertEqual(self._saved()["refresh_token"], "old_refresh")

    @patch("time.sleep")
    @patch("tap_shopify.client.requests.post")
    def test_transient_errors_retry_with_same_refresh_token(self, mock_post, _sleep):
        mock_post.side_effect = [
            _resp(503, {}, "unavailable"),
            _resp(429, {}, "slow down"),
            _resp(200, {"access_token": "a1", "refresh_token": "r1"}),
        ]
        ShopifyClient(self.path, self.cfg)
        self.assertEqual(mock_post.call_count, 3)
        for call in mock_post.call_args_list:
            self.assertEqual(call.kwargs["data"]["refresh_token"], "old_refresh")

    @patch("tap_shopify.client.requests.post", side_effect=requests.exceptions.ConnectionError)
    @patch("time.sleep")
    def test_failed_write_leaves_no_temp_files(self, _sleep, _post):
        with self.assertRaises(requests.exceptions.ConnectionError):
            ShopifyClient(self.path, self.cfg)
        leftovers = [f for f in os.listdir(os.path.dirname(self.path)) if f.endswith(".tmp")]
        self.assertEqual(leftovers, [])

    def test_missing_client_credentials_raises(self):
        cfg = {"shop": "s", "refresh_token": "r", "api_key": "t"}
        with self.assertRaises(ShopifyError):
            ShopifyClient(self.path, cfg)


if __name__ == "__main__":
    unittest.main()
