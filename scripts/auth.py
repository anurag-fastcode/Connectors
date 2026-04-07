"""
scripts/auth.py
---------------
One-time OneDrive OAuth authentication.

Usage:
    python scripts/auth.py

What it does:
    1. Builds a Microsoft OAuth URL (PKCE + CSRF state)
    2. Opens your browser to sign in
    3. Starts a temporary local server to catch the callback
    4. Exchanges the auth code for tokens
    5. Saves the user + tokens to PostgreSQL
    6. Prints your user_id for use with sync.py and embed.py

Run once per user. Tokens are refreshed automatically by sync.py.
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import os
import secrets
import sys
import webbrowser
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread
from urllib.parse import parse_qs, urlencode, urlparse, quote

import httpx
from dotenv import load_dotenv

# ── Load .env from project root ──────────────────────────────────────────────
load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))

# Add project root to path so pipeline imports work
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from pipeline.db import init_pool, close_pool
from pipeline.user_store import UserStore

# ── Config ────────────────────────────────────────────────────────────────────
AUTH_URL    = "https://login.microsoftonline.com/common/oauth2/v2.0/authorize"
TOKEN_URL   = "https://login.microsoftonline.com/common/oauth2/v2.0/token"
SCOPES      = "offline_access Files.Read User.Read"
CALLBACK_PORT = 8000
CALLBACK_PATH = "/auth/onedrive/callback"
REDIRECT_URI  = f"http://localhost:{CALLBACK_PORT}{CALLBACK_PATH}"

# ── PKCE helpers ─────────────────────────────────────────────────────────────

def _code_challenge(verifier: str) -> str:
    digest = hashlib.sha256(verifier.encode()).digest()
    return base64.urlsafe_b64encode(digest).rstrip(b"=").decode()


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
        if parsed.path != CALLBACK_PATH:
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
            b"<html><body><h2>Authentication successful!</h2>"
            b"<p>You can close this tab and return to the terminal.</p></body></html>"
        )

    def log_message(self, *args):
        pass  # suppress request logs


def _start_callback_server() -> HTTPServer:
    server = HTTPServer(("localhost", CALLBACK_PORT), _CallbackHandler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


# ── Main auth flow ────────────────────────────────────────────────────────────

async def main():
    client_id     = os.environ["ONEDRIVE_CLIENT_ID"]
    client_secret = os.environ.get("ONEDRIVE_CLIENT_SECRET", "")
    state_secret  = os.environ.get("STATE_SECRET", secrets.token_hex(32))

    code_verifier  = secrets.token_urlsafe(64)
    code_challenge = _code_challenge(code_verifier)
    state          = _make_state(state_secret)

    params = {
        "client_id":             client_id,
        "response_type":         "code",
        "redirect_uri":          REDIRECT_URI,
        "scope":                 SCOPES,
        "response_mode":         "query",
        "state":                 state,
        "code_challenge":        code_challenge,
        "code_challenge_method": "S256",
    }
    auth_url = f"{AUTH_URL}?{urlencode(params, quote_via=quote)}"

    print("\n── OneDrive Authentication ─────────────────────────────────────")
    print("Starting local callback server on port", CALLBACK_PORT)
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

    code  = _callback_result.get("code")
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
        resp = await client.post(TOKEN_URL, data={
            "client_id":     client_id,
            "client_secret": client_secret,
            "grant_type":    "authorization_code",
            "code":          code,
            "redirect_uri":  REDIRECT_URI,
            "scope":         SCOPES,
            "code_verifier": code_verifier,
        })
        if resp.status_code != 200:
            print(f"\nToken exchange failed ({resp.status_code}):\n{resp.text}")
            sys.exit(1)
        tokens = resp.json()

    access_token  = tokens["access_token"]
    refresh_token = tokens.get("refresh_token")
    expires_in    = int(tokens.get("expires_in", 3600))
    expires_at    = datetime.now(timezone.utc) + timedelta(seconds=expires_in)

    # Fetch user profile
    async with httpx.AsyncClient(timeout=30) as client:
        me_resp = await client.get(
            "https://graph.microsoft.com/v1.0/me",
            headers={"Authorization": f"Bearer {access_token}"},
        )
        me_resp.raise_for_status()
        me = me_resp.json()

    email = me.get("mail") or me.get("userPrincipalName", "")
    name  = me.get("displayName", "")

    # Save to database
    await init_pool()
    store = UserStore()
    user  = await store.upsert_user(
        email=email,
        name=name,
        access_token=access_token,
        refresh_token=refresh_token,
        token_expires_at=expires_at,
    )
    await close_pool()

    print("\n── Authentication successful ────────────────────────────────────")
    print(f"  Email   : {user.email}")
    print(f"  Name    : {name}")
    print(f"  User ID : {user.id}")
    print("\nNext steps:")
    print(f"  python scripts/sync.py  --email {user.email}")
    print(f"  python scripts/embed.py --email {user.email}")
    print("────────────────────────────────────────────────────────────────\n")


if __name__ == "__main__":
    asyncio.run(main())
