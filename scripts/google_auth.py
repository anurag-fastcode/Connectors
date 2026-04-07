"""
scripts/google_auth.py
----------------------
One-time Google Drive OAuth authentication.

Usage:
    python scripts/google_auth.py

What it does:
    1. Builds a Google OAuth URL (PKCE + CSRF state)
    2. Opens your browser to sign in
    3. Starts a temporary local server to catch the callback
    4. Exchanges the auth code for tokens
    5. Saves the user + tokens to PostgreSQL
    6. Prints your user_id for use with google_drive_sync.py and google_drive_embed.py

Run once per user. Tokens are refreshed automatically by google_drive_sync.py.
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

load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from pipeline.db import init_pool, close_pool
from pipeline.user_store import UserStore

AUTH_URL    = "https://accounts.google.com/o/oauth2/v2/auth"
TOKEN_URL   = "https://oauth2.googleapis.com/token"
USER_INFO_URL = "https://www.googleapis.com/oauth2/v2/userinfo"
SCOPES      = [
    "https://www.googleapis.com/auth/drive.readonly",
    "https://www.googleapis.com/auth/drive.metadata.readonly",
]
CALLBACK_PORT = 8000
CALLBACK_PATH = "/auth/google/callback"
REDIRECT_URI  = f"http://localhost:{CALLBACK_PORT}{CALLBACK_PATH}"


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
        pass


def _start_callback_server() -> HTTPServer:
    server = HTTPServer(("localhost", CALLBACK_PORT), _CallbackHandler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


async def main():
    client_id     = os.environ["GOOGLE_CLIENT_ID"]
    client_secret = os.environ["GOOGLE_CLIENT_SECRET"]
    state_secret  = os.environ.get("STATE_SECRET", secrets.token_hex(32))

    code_verifier  = secrets.token_urlsafe(64)
    code_challenge = _code_challenge(code_verifier)
    state          = _make_state(state_secret)

    params = {
        "client_id":             client_id,
        "response_type":         "code",
        "redirect_uri":          REDIRECT_URI,
        "scope":                 " ".join(SCOPES),
        "state":                 state,
        "code_challenge":        code_challenge,
        "code_challenge_method": "S256",
        "access_type":           "offline",
        "prompt":                "consent",
    }
    auth_url = f"{AUTH_URL}?{urlencode(params, quote_via=quote)}"

    print("\n── Google Drive Authentication ─────────────────────────────────")
    print("Starting local callback server on port", CALLBACK_PORT)
    server = _start_callback_server()

    print("Opening browser for sign-in…")
    webbrowser.open(auth_url)
    print("If the browser did not open, visit:\n", auth_url)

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

    print("\nExchanging code for tokens…")
    async with httpx.AsyncClient(timeout=30) as client:
        resp = await client.post(TOKEN_URL, data={
            "client_id":     client_id,
            "client_secret": client_secret,
            "grant_type":    "authorization_code",
            "code":          code,
            "redirect_uri":  REDIRECT_URI,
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

    async with httpx.AsyncClient(timeout=30) as client:
        me_resp = await client.get(
            "https://www.googleapis.com/drive/v3/about?fields=user",
            headers={"Authorization": f"Bearer {access_token}"},
        )
        me_resp.raise_for_status()
        me = me_resp.json()

    user_data = me.get("user", {})
    email = user_data.get("emailAddress", "")
    name  = user_data.get("displayName", "")

    await init_pool()
    store = UserStore()
    
    existing = await store.get_user_by_email(email)
    if existing:
        user = existing
        config = user.onedrive_config or {}
        config["google_access_token"] = access_token
        config["google_refresh_token"] = refresh_token
        config["google_token_expires_at"] = expires_at.isoformat()
        await store.update_onedrive_config(user.id, config)
    else:
        user = await store.upsert_user(
            email=email,
            name=name,
            access_token=access_token,
            refresh_token=refresh_token,
            token_expires_at=expires_at,
        )
        config = user.onedrive_config or {}
        config["google_access_token"] = access_token
        config["google_refresh_token"] = refresh_token
        config["google_token_expires_at"] = expires_at.isoformat()
        await store.update_onedrive_config(user.id, config)
    
    await close_pool()

    print("\n── Authentication successful ────────────────────────────────────")
    print(f"  Email   : {email}")
    print(f"  Name    : {name}")
    print(f"  User ID : {user.id}")
    print("\nNext steps:")
    print(f"  python scripts/google_drive_sync.py  --email {email}")
    print(f"  python scripts/google_drive_embed.py --email {email}")
    print("────────────────────────────────────────────────────────────────\n")


if __name__ == "__main__":
    asyncio.run(main())
