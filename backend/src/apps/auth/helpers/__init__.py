from __future__ import annotations
from .guards import (
    get_current_user, get_optional_user,
    optional_principal, require_principal, require_scope,
)
from .oauth import (
    GoogleOAuthClient, GoogleRefreshPayload, GoogleTokenPayload,
    exchange_google_code, exchange_google_code_async, get_google_auth_url,
    issue_oauth_state, refresh_google_access_token, refresh_google_access_token_async,
    verify_oauth_state,
)
from .schema import AuthSessionBundle, Principal, ProviderCredential, TokenClaims
from .tokens import (
    TokenPayload, create_token, decode_token, decode_token_claims,
    hash_password, issue_refresh_token, parse_refresh_token, verify_password,
)
from .vault import decrypt_secret, encrypt_secret

__all__ = [
    # guards.py
    "get_current_user", "get_optional_user",
    "optional_principal", "require_principal", "require_scope",
    # oauth.py
    "GoogleOAuthClient", "GoogleRefreshPayload", "GoogleTokenPayload",
    "exchange_google_code", "exchange_google_code_async", "get_google_auth_url",
    "issue_oauth_state", "refresh_google_access_token", "refresh_google_access_token_async",
    "verify_oauth_state",
    # schema.py
    "AuthSessionBundle", "Principal", "ProviderCredential", "TokenClaims",
    # tokens.py
    "TokenPayload", "create_token", "decode_token", "decode_token_claims",
    "hash_password", "issue_refresh_token", "parse_refresh_token", "verify_password",
    # vault.py
    "decrypt_secret", "encrypt_secret",
]
