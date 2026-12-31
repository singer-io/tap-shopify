import json
import os
import tempfile
import urllib.error
import backoff
import requests
import shopify
import singer
from tap_shopify.exceptions import ShopifyError

LOGGER = singer.get_logger()

SHOPIFY_API_VERSION = '2026-10'

def uses_refresh_token(config):
    """True when the connection holds an expiring-token pair (OAuth, rotating refresh token)."""
    return bool(config.get('refresh_token'))


def needs_client(config):
    """Decide whether a ShopifyClient is needed to manage tokens for this config.

    - refresh_token present      -> expiring OAuth token, refresh via refresh_token grant
    - client_id present, no
      static api_key             -> bring-your-own-app, client credentials grant
    - otherwise (a static api_key, even if client_id/client_secret were injected
      for a connection that has not been migrated yet) -> legacy static token
    """
    if uses_refresh_token(config):
        return True
    return 'client_id' in config and not config.get('api_key')


class ShopifyClient:
    """
    Handles Shopify authentication.

    Two modes:
    - Client credentials grant (bring-your-own-app): fetches a token when none is
      present and re-fetches it on a 401.
    - Refresh token grant (OAuth with expiring offline tokens): exchanges the stored
      refresh token for a new access token on startup and on a 401. Shopify rotates
      the refresh token on every refresh, so the new pair is written back to the
      config file immediately, before the new token is used.
    """

    def __init__(self, config_path, config):
        self.config_path = config_path
        self.config = config
        self.access_token = config.get('access_token') or config.get('api_key')

        if uses_refresh_token(config):
            # The stored access token lives for about an hour, so it is almost
            # certainly expired by the next run. Always renew at startup.
            self._refresh_access_token()
        elif not self.access_token:
            self._refresh_access_token()


    # pylint: disable=broad-exception-caught
    @backoff.on_exception(backoff.expo,
                          requests.exceptions.RequestException,
                          max_tries=3,
                          factor=2)
    def _refresh_access_token(self):
        """Obtain a new access token (refresh token grant or client credentials grant)."""
        shop = self.config['shop']
        use_refresh_token = uses_refresh_token(self.config)

        if 'client_id' not in self.config or 'client_secret' not in self.config:
            raise ShopifyError(
                ValueError("missing client credentials"),
                "client_id and client_secret are required to obtain an access token."
            )

        token_url = f"https://{shop}.myshopify.com/admin/oauth/access_token"
        payload = {
            "client_id": self.config['client_id'],
            "client_secret": self.config['client_secret'],
        }

        if use_refresh_token:
            # Shopify documents the refresh request as form-encoded.
            payload["grant_type"] = "refresh_token"
            payload["refresh_token"] = self.config['refresh_token']
            LOGGER.info("Requesting new access token via refresh token grant")
            response = requests.post(token_url, data=payload,
                                     headers={"Accept": "application/json"},
                                     timeout=30)
        else:
            payload["grant_type"] = "client_credentials"
            LOGGER.info("Requesting new access token via client credentials grant")
            response = requests.post(token_url, json=payload,
                                     headers={"Accept": "application/json"},
                                     timeout=30)

        if response.status_code != 200:
            try:
                error_data = response.json()
                error_detail = (
                    error_data.get('error_description')
                    or error_data.get('error')
                    or response.text
                )
            except Exception:
                error_detail = response.text

            # 429 and 5xx are transient. The refresh token has not been consumed,
            # so retrying with the same one is safe.
            if use_refresh_token and (response.status_code == 429 or response.status_code >= 500):
                raise requests.exceptions.HTTPError(
                    f"Transient error refreshing token. Status: {response.status_code}. {error_detail}"
                )

            message = (f"Failed to obtain access token. "
                       f"Status: {response.status_code}. {error_detail}")
            if use_refresh_token and response.status_code in (400, 401):
                message += (" The refresh token is no longer valid; "
                            "the connection must be re-authorized.")

            raise ShopifyError(
                urllib.error.HTTPError(
                    url=token_url,
                    code=response.status_code,
                    msg=error_detail,
                    hdrs={},
                    fp=None
                ),
                message
            )

        token_data = response.json()
        self.access_token = token_data['access_token']

        # Update config in memory
        self.config['access_token'] = self.access_token

        if use_refresh_token:
            new_refresh_token = token_data.get('refresh_token')
            if not new_refresh_token:
                raise ShopifyError(
                    ValueError("missing refresh_token"),
                    "Shopify did not return a refresh_token. Refusing to continue "
                    "because the connection could not be refreshed on the next run."
                )
            self.config['refresh_token'] = new_refresh_token
            # Keep the static-token key (used by OAuth connections) in step.
            if 'api_key' in self.config:
                self.config['api_key'] = self.access_token

        # Write back to config file. For refresh tokens this must happen before the
        # new access token is used: the previous refresh token is superseded.
        self._write_config()

    def _write_config(self):
        """Save updated config (with new token) back to config file.

        The file is replaced atomically so a crash mid-write cannot lose the
        rotated refresh token.
        """
        LOGGER.info("Saving credentials back to config")

        with open(self.config_path, 'r', encoding='utf-8') as f:
            config = json.load(f)

        if uses_refresh_token(self.config):
            config['refresh_token'] = self.config['refresh_token']
            # OAuth connections persist the token under api_key; BYOA under access_token.
            token_key = 'api_key' if 'api_key' in config else 'access_token'
            config[token_key] = self.config['access_token']
        else:
            config['access_token'] = self.config['access_token']

        directory = os.path.dirname(os.path.abspath(self.config_path))
        fd, tmp_path = tempfile.mkstemp(dir=directory, suffix='.tmp')
        try:
            with os.fdopen(fd, 'w', encoding='utf-8') as f:
                json.dump(config, f, indent=2)
                f.flush()
                os.fsync(f.fileno())
            os.chmod(tmp_path, os.stat(self.config_path).st_mode & 0o777)
            os.replace(tmp_path, self.config_path)
        except Exception:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
            raise

    def refresh_token(self):
        """Force a token refresh. Called when the API returns a 401 (token expired or revoked)."""
        self._refresh_access_token()

    def reinitialize_session(self):
        """Reinitialize the Shopify session with the current access token."""
        # Avoid a circular import: stream registration imports this module's API version.
        from tap_shopify.streams.base import get_request_timeout  # pylint: disable=import-outside-toplevel

        session = shopify.Session(self.config['shop'], SHOPIFY_API_VERSION, self.access_token)
        shopify.ShopifyResource.activate_session(session)

        # set request timeout
        shopify.Shop.set_timeout(get_request_timeout())
        LOGGER.info("Shopify session reinitialized with refreshed token")
