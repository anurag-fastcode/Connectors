from __future__ import annotations

import base64
import hashlib
import hmac
import os
import secrets
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode, quote

import logging

import httpx
from fastapi import APIRouter, HTTPException, Query

from pipeline.user_store import UserStore

logger = logging.getLogger(__name__)

router = APIRouter()

# ---------------------------------------------------------------------------
# OneDrive (Microsoft) constants
# ---------------------------------------------------------------------------

# /consumers = personal Microsoft accounts (Outlook, Hotmail, Live)
# /common    = both personal + work accounts
AUTH_URL  = "https://login.microsoftonline.com/common/oauth2/v2.0/authorize"
TOKEN_URL = "https://login.microsoftonline.com/common/oauth2/v2.0/token"

# Files.ReadWrite = read/write user's own files — no admin consent needed
GRAPH_SCOPES = "offline_access Files.Read User.Read"

_STATE_SECRET = os.environ.get("STATE_SECRET", secrets.token_hex(32))

# In-memory PKCE store keyed by state (use Redis in production)
_pkce_store: dict[str, str] = {}

# ---------------------------------------------------------------------------
# Google Drive constants
# ---------------------------------------------------------------------------

GOOGLE_AUTH_URL  = "https://accounts.google.com/o/oauth2/v2/auth"
GOOGLE_TOKEN_URL = "https://oauth2.googleapis.com/token"
GOOGLE_SCOPES    = [
    "https://www.googleapis.com/auth/drive.readonly",
    "https://www.googleapis.com/auth/drive.metadata.readonly",
]

# In-memory PKCE store for Google (use Redis in production)
_google_pkce_store: dict[str, str] = {}


# ---------------------------------------------------------------------------
# Step 1: Get OAuth URL — no tenant_id needed, just call this directly
# ---------------------------------------------------------------------------

@router.get("/onedrive/connect")
async def onedrive_connect():
    """
    Returns a Microsoft OAuth URL.
    The user opens this URL, signs in with their personal Outlook/Hotmail account,
    and is redirected to /auth/onedrive/callback.
    No pre-registration required.
    """
    client_id    = os.environ["ONEDRIVE_CLIENT_ID"]
    redirect_uri = os.environ["ONEDRIVE_REDIRECT_URI"]

    # PKCE
    code_verifier  = secrets.token_urlsafe(64)
    code_challenge = _generate_code_challenge(code_verifier)

    # CSRF state (no tenant_id — just a nonce)
    nonce = secrets.token_urlsafe(16)
    sig   = hmac.new(
        _STATE_SECRET.encode(), nonce.encode(), hashlib.sha256
    ).hexdigest()[:16]
    state = f"{nonce}:{sig}"

    _pkce_store[state] = code_verifier

    params = {
        "client_id":             client_id,
        "response_type":         "code",
        "redirect_uri":          redirect_uri,
        "scope":                 GRAPH_SCOPES,
        "response_mode":         "query",
        "state":                 state,
        "code_challenge":        code_challenge,
        "code_challenge_method": "S256",
    }

    auth_url = f"{AUTH_URL}?{urlencode(params, quote_via=quote)}"
    return {"auth_url": auth_url}


# ---------------------------------------------------------------------------
# Step 2: Callback — auto-creates user and stores tokens
# ---------------------------------------------------------------------------

@router.get("/onedrive/callback")
async def onedrive_callback(
    state: str = Query(...),
    code:  str = Query(None),
    error: str = Query(None),
    error_description: str = Query(None),
):
    """
    Microsoft redirects here after the user logs in.
    Auto-creates a user record and stores OAuth tokens.
    Returns the user_id to use for all subsequent API calls.
    """
    if error:
        raise HTTPException(
            status_code=400,
            detail=f"OAuth error: {error} — {error_description}",
        )

    if not code:
        raise HTTPException(status_code=400, detail="Missing authorization code")

    # Verify CSRF state
    code_verifier = _pkce_store.pop(state, None)
    if not code_verifier or not _verify_state(state):
        raise HTTPException(status_code=400, detail="Invalid or expired state")

    client_id     = os.environ["ONEDRIVE_CLIENT_ID"]
    client_secret = os.environ.get("ONEDRIVE_CLIENT_SECRET", "")
    redirect_uri  = os.environ["ONEDRIVE_REDIRECT_URI"]

    # Exchange code for tokens
    async with httpx.AsyncClient(timeout=30) as client:
        resp = await client.post(
            TOKEN_URL,
            data={
                "client_id":     client_id,
                "client_secret": client_secret,
                "grant_type":    "authorization_code",
                "code":          code,
                "redirect_uri":  redirect_uri,
                "scope":         GRAPH_SCOPES,
                "code_verifier": code_verifier,
            },
        )
        if resp.status_code != 200:
            logger.error("Token exchange failed %s: %s", resp.status_code, resp.text)
            raise HTTPException(
                status_code=502,
                detail=f"Token exchange failed: {resp.text}",
            )
        tokens = resp.json()

    access_token  = tokens["access_token"]
    refresh_token = tokens.get("refresh_token")
    expires_in    = int(tokens.get("expires_in", 3600))
    expires_at    = datetime.now(timezone.utc) + timedelta(seconds=expires_in)

    # Fetch the user's profile from Graph API
    async with httpx.AsyncClient(timeout=30) as client:
        me_resp = await client.get(
            "https://graph.microsoft.com/v1.0/me",
            headers={"Authorization": f"Bearer {access_token}"},
        )
        me_resp.raise_for_status()
        me = me_resp.json()

    email = me.get("mail") or me.get("userPrincipalName", "")
    name  = me.get("displayName", "")

    # Create or update the user record with tokens
    store = UserStore()
    user  = await store.upsert_user(
        email=email,
        name=name,
        access_token=access_token,
        refresh_token=refresh_token,
        token_expires_at=expires_at,
    )

    return {
        "user_id":  str(user.id),
        "email":    user.email,
        "provider": "onedrive",
    }


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _generate_code_challenge(verifier: str) -> str:
    digest = hashlib.sha256(verifier.encode()).digest()
    return base64.urlsafe_b64encode(digest).rstrip(b"=").decode()


def _verify_state(state: str) -> bool:
    try:
        nonce, received_sig = state.rsplit(":", 1)
        expected_sig = hmac.new(
            _STATE_SECRET.encode(), nonce.encode(), hashlib.sha256
        ).hexdigest()[:16]
        return hmac.compare_digest(expected_sig, received_sig)
    except Exception:
        return False


def _make_state(secret: str) -> str:
    nonce = secrets.token_urlsafe(16)
    sig   = hmac.new(secret.encode(), nonce.encode(), hashlib.sha256).hexdigest()[:16]
    return f"{nonce}:{sig}"


def _verify_google_state(state: str) -> bool:
    try:
        nonce, received_sig = state.rsplit(":", 1)
        expected_sig = hmac.new(
            _STATE_SECRET.encode(), nonce.encode(), hashlib.sha256
        ).hexdigest()[:16]
        return hmac.compare_digest(expected_sig, received_sig)
    except Exception:
        return False


# ---------------------------------------------------------------------------
# Google Drive OAuth — Step 1: Get auth URL
# ---------------------------------------------------------------------------

@router.get("/google/connect")
async def google_connect():
    """
    Returns a Google OAuth URL.
    The user opens this URL, signs in with their Google account,
    and is redirected to /auth/google/callback.
    """
    client_id    = os.environ["GOOGLE_CLIENT_ID"]
    redirect_uri = os.environ["GOOGLE_REDIRECT_URI"]

    code_verifier  = secrets.token_urlsafe(64)
    code_challenge = _generate_code_challenge(code_verifier)
    state          = _make_state(_STATE_SECRET)

    _google_pkce_store[state] = code_verifier

    params = {
        "client_id":             client_id,
        "response_type":         "code",
        "redirect_uri":          redirect_uri,
        "scope":                 " ".join(GOOGLE_SCOPES),
        "state":                 state,
        "code_challenge":        code_challenge,
        "code_challenge_method": "S256",
        "access_type":           "offline",
        "prompt":                "consent",
    }

    auth_url = f"{GOOGLE_AUTH_URL}?{urlencode(params, quote_via=quote)}"
    return {"auth_url": auth_url}


# ---------------------------------------------------------------------------
# Google Drive OAuth — Step 2: Callback
# ---------------------------------------------------------------------------

@router.get("/google/callback")
async def google_callback(
    state: str = Query(...),
    code:  str = Query(None),
    error: str = Query(None),
    error_description: str = Query(None),
):
    """
    Google redirects here after the user grants Drive access.
    Auto-creates or updates the user record and stores OAuth tokens.
    Returns user_id for subsequent API calls.
    """
    if error:
        raise HTTPException(
            status_code=400,
            detail=f"OAuth error: {error} — {error_description}",
        )

    if not code:
        raise HTTPException(status_code=400, detail="Missing authorization code")

    code_verifier = _google_pkce_store.pop(state, None)
    if not code_verifier or not _verify_google_state(state):
        raise HTTPException(status_code=400, detail="Invalid or expired state")

    client_id     = os.environ["GOOGLE_CLIENT_ID"]
    client_secret = os.environ["GOOGLE_CLIENT_SECRET"]
    redirect_uri  = os.environ["GOOGLE_REDIRECT_URI"]

    # Exchange code for tokens
    async with httpx.AsyncClient(timeout=30) as client:
        resp = await client.post(
            GOOGLE_TOKEN_URL,
            data={
                "client_id":     client_id,
                "client_secret": client_secret,
                "grant_type":    "authorization_code",
                "code":          code,
                "redirect_uri":  redirect_uri,
                "code_verifier": code_verifier,
            },
        )
        if resp.status_code != 200:
            logger.error("Google token exchange failed %s: %s", resp.status_code, resp.text)
            raise HTTPException(status_code=502, detail=f"Token exchange failed: {resp.text}")
        tokens = resp.json()

    access_token  = tokens["access_token"]
    refresh_token = tokens.get("refresh_token")
    expires_in    = int(tokens.get("expires_in", 3600))
    expires_at    = datetime.now(timezone.utc) + timedelta(seconds=expires_in)

    # Fetch Google user profile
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

    store = UserStore()
    existing = await store.get_user_by_email(email)

    if existing:
        user = existing
        config = user.onedrive_config or {}
    else:
        user = await store.upsert_user(
            email=email,
            name=name,
            access_token=access_token,
            refresh_token=refresh_token,
            token_expires_at=expires_at,
        )
        config = user.onedrive_config or {}

    config["google_access_token"]    = access_token
    config["google_refresh_token"]   = refresh_token
    config["google_token_expires_at"] = expires_at.isoformat()
    await store.update_onedrive_config(user.id, config)

    return {
        "user_id":  str(user.id),
        "email":    email,
        "provider": "google_drive",
    }
