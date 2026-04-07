"""
scripts/jira_auth.py
---------------------
One-time Jira OAuth 2.0 (3LO) authentication.

Usage:
    python scripts/jira_auth.py

Required .env variables:
    JIRA_API_KEY     — OAuth client ID (from Atlassian Developer Console)
    JIRA_API_SECRET  — OAuth client secret

What it does:
    1. Builds an Atlassian OAuth 2.0 authorization URL
    2. Opens your browser to sign in and grant access
    3. Starts a temporary local server to catch the callback
    4. Exchanges the auth code for access + refresh tokens
    5. Fetches your accessible Jira sites (cloud ID + site URL)
    6. Saves user + tokens + site config to PostgreSQL
    7. Prints your user_id for use with jira_sync.py and jira_embed.py

Run once per Jira account. Re-run when the token expires.
"""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import os
import secrets
import sys
import webbrowser
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread
from urllib.parse import parse_qs, urlencode, urlparse, quote

import httpx
from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from pipeline.db import close_pool, init_pool
from pipeline.user_store import UserStore

# ── Atlassian OAuth 2.0 endpoints ────────────────────────────────────────────
AUTH_URL     = "https://auth.atlassian.com/authorize"
TOKEN_URL    = "https://auth.atlassian.com/oauth/token"
RESOURCES_URL = "https://api.atlassian.com/oauth/token/accessible-resources"

# Scopes — must match what is enabled in your Atlassian app's Permissions tab:
#   read:jira-work  — read issues, projects, comments, worklogs
#   read:jira-user  — read reporter/assignee info + /rest/api/3/myself (email, displayName)
#   offline_access  — get a refresh token so jira_sync.py never needs re-auth
SCOPES = "read:jira-work read:jira-user offline_access"

CALLBACK_PORT = 8000
CALLBACK_PATH = "/auth/atlassian/callback"
REDIRECT_URI  = f"http://localhost:{CALLBACK_PORT}{CALLBACK_PATH}"

# ── CSRF state helpers ────────────────────────────────────────────────────────

def _make_state(secret: str) -> str:
    nonce = secrets.token_urlsafe(16)
    sig   = hmac.new(secret.encode(), nonce.encode(), hashlib.sha256).hexdigest()[:16]
    return f"{nonce}:{sig}"


def _verify_state(state: str, secret: str) -> bool:
    try:
        nonce, sig = state.rsplit(":", 1)
        expected = hmac.new(secret.encode(), nonce.encode(), hashlib.sha256).hexdigest()[:16]
        return hmac.compare_digest(expected, sig)
    except Exception:
        return False


# ── Temporary callback server ─────────────────────────────────────────────────

_callback_result: dict = {}


class _CallbackHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path != CALLBACK_PATH:  # /auth/atlassian/callback
            self.send_response(404)
            self.end_headers()
            return

        params = parse_qs(parsed.query)
        _callback_result["code"]  = params.get("code",  [None])[0]
        _callback_result["state"] = params.get("state", [None])[0]
        _callback_result["error"] = params.get("error", [None])[0]

        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.end_headers()
        self.wfile.write(
            b"<html><body><h2>Jira authentication successful!</h2>"
            b"<p>You can close this tab and return to the terminal.</p></body></html>"
        )

    def log_message(self, *args):
        pass


def _start_callback_server() -> HTTPServer:
    server = HTTPServer(("localhost", CALLBACK_PORT), _CallbackHandler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


# ── Main auth flow ────────────────────────────────────────────────────────────

async def main() -> None:
    client_id     = os.environ.get("JIRA_API_KEY", "").strip()
    client_secret = os.environ.get("JIRA_API_SECRET", "").strip()
    state_secret  = os.environ.get("STATE_SECRET", secrets.token_hex(32))

    if not client_id or not client_secret:
        print("\nMissing JIRA_API_KEY or JIRA_API_SECRET in .env\n")
        sys.exit(1)

    state = _make_state(state_secret)

    params = {
        "audience":      "api.atlassian.com",
        "client_id":     client_id,
        "scope":         SCOPES,
        "redirect_uri":  REDIRECT_URI,
        "state":         state,
        "response_type": "code",
        "prompt":        "consent",
    }
    auth_url = f"{AUTH_URL}?{urlencode(params, quote_via=quote)}"

    print("\n── Jira OAuth Authentication ───────────────────────────────────")
    print(f"Starting local callback server on port {CALLBACK_PORT}")
    server = _start_callback_server()

    print("Opening browser for sign-in…")
    webbrowser.open(auth_url)
    print("If the browser did not open, visit:\n", auth_url)

    # Wait for callback (poll every 0.2s, timeout 120s)
    for _ in range(600):
        if _callback_result:
            break
        await asyncio.sleep(0.2)
    else:
        print("\nTimed out waiting for OAuth callback. Please try again.")
        server.shutdown()
        sys.exit(1)

    server.shutdown()

    if _callback_result.get("error"):
        print(f"\nOAuth error: {_callback_result['error']}")
        sys.exit(1)

    code       = _callback_result.get("code")
    rcvd_state = _callback_result.get("state")

    if not code:
        print("\nNo authorization code received.")
        sys.exit(1)

    if not _verify_state(rcvd_state, state_secret):
        print("\nState mismatch — possible CSRF. Aborting.")
        sys.exit(1)

    # Exchange code for tokens
    print("\nExchanging code for tokens…")
    async with httpx.AsyncClient(timeout=30) as client:
        resp = await client.post(TOKEN_URL, json={
            "grant_type":    "authorization_code",
            "client_id":     client_id,
            "client_secret": client_secret,
            "code":          code,
            "redirect_uri":  REDIRECT_URI,
        })
        if resp.status_code != 200:
            print(f"\nToken exchange failed ({resp.status_code}):\n{resp.text}")
            sys.exit(1)
        tokens = resp.json()

    access_token  = tokens["access_token"]
    refresh_token = tokens.get("refresh_token")

    # Fetch accessible Jira sites
    print("Fetching accessible Jira sites…")
    async with httpx.AsyncClient(timeout=30) as client:
        sites_resp = await client.get(
            RESOURCES_URL,
            headers={"Authorization": f"Bearer {access_token}"},
        )
        sites_resp.raise_for_status()
        sites = sites_resp.json()

    if not sites:
        print("\nNo accessible Jira sites found for this account.")
        print("Make sure your OAuth app has the correct scopes and the user has Jira access.")
        sys.exit(1)

    # If multiple sites, use the first one (or prompt)
    if len(sites) > 1:
        print("\nMultiple Jira sites found:")
        for i, s in enumerate(sites):
            print(f"  [{i}] {s['name']} — {s['url']}")
        choice = input("\nEnter site number to use [0]: ").strip() or "0"
        site = sites[int(choice)]
    else:
        site = sites[0]

    cloud_id = site["id"]
    site_url = site["url"]
    site_name = site.get("name", site_url)

    # Fetch user profile from Atlassian
    print("Fetching user profile…")
    api_base = f"https://api.atlassian.com/ex/jira/{cloud_id}"
    async with httpx.AsyncClient(timeout=30) as client:
        me_resp = await client.get(
            f"{api_base}/rest/api/3/myself",
            headers={"Authorization": f"Bearer {access_token}"},
        )
        me_resp.raise_for_status()
        me = me_resp.json()

    email = (me.get("emailAddress") or "").strip().lower()
    name  = me.get("displayName", "")

    if not email:
        print("\nCould not fetch email from Jira profile.")
        print("Make sure the 'read:jira-user' scope is enabled in your Atlassian app.")
        sys.exit(1)

    # Save to database
    await init_pool()
    store = UserStore()

    # Upsert user without touching access_token/refresh_token columns —
    # those are reserved for OneDrive. Jira tokens live in onedrive_config JSONB.
    user = await store.upsert_user(
        email=email,
        name=name,
        access_token=None,       # do NOT overwrite OneDrive token
        refresh_token=None,      # do NOT overwrite OneDrive refresh token
        token_expires_at=None,
    )

    # Store Jira tokens + site config inside onedrive_config JSONB.
    # Merging into existing config preserves any OneDrive keys already there.
    existing_config = user.onedrive_config or {}
    await store.update_onedrive_config(user.id, {
        **existing_config,
        "jira_cloud_id":      cloud_id,
        "jira_site_url":      site_url,
        "jira_site_name":     site_name,
        "jira_access_token":  access_token,
        "jira_refresh_token": refresh_token,
    })

    await close_pool()

    print("\n── Authentication successful ────────────────────────────────────")
    print(f"  Email   : {email}")
    print(f"  Name    : {name}")
    print(f"  Site    : {site_name} ({site_url})")
    print(f"  User ID : {user.id}")
    print("\nNext steps:")
    print(f"  python scripts/jira_sync.py  --email {email}")
    print(f"  python scripts/jira_embed.py --email {email}")
    print("────────────────────────────────────────────────────────────────\n")


if __name__ == "__main__":
    asyncio.run(main())
