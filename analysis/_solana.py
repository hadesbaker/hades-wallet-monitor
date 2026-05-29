"""Shared helpers for analysis scripts that hit the Solana RPC.

Stdlib only — no pandas, no requests, no base58 package. Imports from this
module in any analysis/*.py give you everything the Rust bot has on the
collection side: pool discovery, vault-balance-to-price math, signature
pagination, and base58 encode/decode for raw account-key parsing.

The `.env` file at the repo root is consulted for SOLANA_RPC_URL the first
time any script needs it. Process-level cache so repeated calls in the same
run don't re-parse the file.
"""

from __future__ import annotations

import json
import os
import ssl
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DOTENV = ROOT / ".env"

# ---------------------------------------------------------------------------
# Constants — match src/pumpswap.rs + src/parse.rs exactly.
# ---------------------------------------------------------------------------

PUMP_FUN_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
PUMP_SWAP_PROGRAM_ID = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
WSOL_MINT = "So11111111111111111111111111111111111111112"

# pump.fun mints are always 6 decimals; WSOL is always 9.
BASE_DECIMAL_FACTOR = 1_000_000
SOL_DECIMAL_FACTOR = 1_000_000_000


# ---------------------------------------------------------------------------
# .env loader
# ---------------------------------------------------------------------------

_ENV_CACHE: dict | None = None


def load_env() -> dict:
    """Parse the project's .env file and return a {key: value} dict.
    Empty dict if .env is missing — caller can still read os.environ."""
    global _ENV_CACHE
    if _ENV_CACHE is not None:
        return _ENV_CACHE
    env: dict[str, str] = {}
    if DOTENV.exists():
        with DOTENV.open() as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip().strip('"').strip("'")
    _ENV_CACHE = env
    return env


def rpc_url() -> str:
    """Look up SOLANA_RPC_URL from .env then os.environ. Hard-exits on missing."""
    env = load_env()
    url = env.get("SOLANA_RPC_URL") or os.environ.get("SOLANA_RPC_URL")
    if not url:
        print("error: SOLANA_RPC_URL not set in .env or environment", file=sys.stderr)
        sys.exit(1)
    return url


# ---------------------------------------------------------------------------
# base58
# ---------------------------------------------------------------------------

_B58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
_B58_INDEX = {c: i for i, c in enumerate(_B58_ALPHABET)}


def b58encode(data: bytes) -> str:
    """Encode bytes as a base58 string. Matches Solana's pubkey encoding."""
    n = int.from_bytes(data, "big") if data else 0
    out = ""
    while n > 0:
        n, r = divmod(n, 58)
        out = _B58_ALPHABET[r] + out
    # leading zero bytes encode as '1's
    for byte in data:
        if byte == 0:
            out = "1" + out
        else:
            break
    return out or "1"


def b58decode(s: str) -> bytes:
    """Decode a base58 string to bytes."""
    n = 0
    for c in s:
        if c not in _B58_INDEX:
            raise ValueError(f"invalid base58 char {c!r}")
        n = n * 58 + _B58_INDEX[c]
    raw = n.to_bytes((n.bit_length() + 7) // 8, "big") if n else b""
    for c in s:
        if c != "1":
            break
        raw = b"\x00" + raw
    return raw


# ---------------------------------------------------------------------------
# RPC call with retry/backoff
# ---------------------------------------------------------------------------


def _build_ssl_context() -> ssl.SSLContext:
    """SSL context that works on the python.org installer on macOS, which
    ships without root certs unless `Install Certificates.command` was run.
    We try the default context first, then layer in the system cert bundle
    from common locations, then certifi as a final fallback."""
    ctx = ssl.create_default_context()
    candidates = [
        "/etc/ssl/cert.pem",                    # macOS Catalina+, BSDs
        "/etc/ssl/certs/ca-certificates.crt",   # Debian/Ubuntu/Alpine
        "/etc/pki/tls/certs/ca-bundle.crt",     # RHEL/CentOS/Fedora
    ]
    for path in candidates:
        if os.path.exists(path):
            try:
                ctx.load_verify_locations(cafile=path)
            except OSError:
                pass
    try:
        import certifi  # only if installed
        ctx.load_verify_locations(cafile=certifi.where())
    except ImportError:
        pass
    return ctx


_SSL_CTX = _build_ssl_context()


def rpc_call(
    method: str,
    params: list,
    *,
    url: str | None = None,
    retries: int = 5,
    base_backoff: float = 0.5,
    max_backoff: float = 5.0,
    timeout: float = 25.0,
) -> object:
    """Single JSON-RPC call with exponential backoff. Returns the `result`
    field of the JSON-RPC response, or raises RuntimeError after exhausting
    retries.

    Errors retried:
      - URLError / ConnectionError / TimeoutError (transient network)
      - HTTP 408/429/5xx
      - JSON-RPC errors with code in {-32005, -32603} (server overloaded / busy)
    Other JSON-RPC errors raise immediately — they're our bug, not transient.
    """
    target = url or rpc_url()
    body = json.dumps(
        {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    ).encode()
    delay = base_backoff
    last_err = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(
                target,
                data=body,
                headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(req, timeout=timeout, context=_SSL_CTX) as resp:
                payload = json.load(resp)
        except urllib.error.HTTPError as e:
            last_err = f"HTTP {e.code}"
            if e.code in (408, 429) or e.code >= 500:
                pass  # retry
            else:
                raise RuntimeError(f"rpc {method}: HTTP {e.code}")
        except (
            urllib.error.URLError,
            ConnectionError,
            TimeoutError,
            json.JSONDecodeError,
        ) as e:
            last_err = repr(e)
        else:
            if "error" in payload:
                err = payload["error"]
                code = err.get("code") if isinstance(err, dict) else None
                if code in (-32005, -32603):
                    last_err = f"server busy: {err}"
                else:
                    raise RuntimeError(f"rpc {method}: {err}")
            else:
                return payload.get("result")
        if attempt + 1 < retries:
            time.sleep(delay)
            delay = min(delay * 2, max_backoff)
    raise RuntimeError(f"rpc {method} failed after {retries} attempts: {last_err}")


# ---------------------------------------------------------------------------
# PumpSwap pool discovery — mirrors src/pumpswap.rs::find_pool exactly
# ---------------------------------------------------------------------------


def discover_pool(mint: str) -> dict | None:
    """Discover the PumpSwap pool, base_vault, and quote_vault for `mint`.

    Returns None if no PumpSwap pool exists (e.g. token hasn't graduated)
    or if any RPC step returns no data.

    Algorithm (same as src/pumpswap.rs):
      1. getTokenLargestAccounts(mint) → top SPL token accounts holding mint
      2. getMultipleAccounts on top 10 → extract owner pubkeys (bytes 32..64
         of the SPL token account data)
      3. getMultipleAccounts on those owner pubkeys → find one whose
         account.owner == PumpSwap program ID. That pubkey is the pool;
         the corresponding token account at step 1 is the base vault.
      4. getTokenAccountsByOwner(pool, mint=WSOL) → quote vault
    """
    import base64

    largest = rpc_call("getTokenLargestAccounts", [mint])
    if not largest or not largest.get("value"):
        return None
    ta_pubkeys = [a["address"] for a in largest["value"][:10]]
    if not ta_pubkeys:
        return None

    ta_resp = rpc_call(
        "getMultipleAccounts",
        [ta_pubkeys, {"encoding": "base64"}],
    )
    owner_to_ta_idx: list[tuple[str, int]] = []
    for ta_idx, acc in enumerate(ta_resp["value"]):
        if acc is None:
            continue
        raw = base64.b64decode(acc["data"][0])
        if len(raw) < 64:
            continue
        owner_pk = b58encode(raw[32:64])
        owner_to_ta_idx.append((owner_pk, ta_idx))

    if not owner_to_ta_idx:
        return None

    owner_pubkeys = [o for o, _ in owner_to_ta_idx]
    owner_resp = rpc_call(
        "getMultipleAccounts",
        [owner_pubkeys, {"encoding": "base64"}],
    )

    pool_id: str | None = None
    base_vault: str | None = None
    for i, acc in enumerate(owner_resp["value"]):
        if acc is None:
            continue
        if acc["owner"] == PUMP_SWAP_PROGRAM_ID:
            pool_id = owner_pubkeys[i]
            base_vault = ta_pubkeys[owner_to_ta_idx[i][1]]
            break
    if pool_id is None:
        return None

    wsol_resp = rpc_call(
        "getTokenAccountsByOwner",
        [pool_id, {"mint": WSOL_MINT}, {"encoding": "base64"}],
    )
    if not wsol_resp or not wsol_resp.get("value"):
        return None
    quote_vault = wsol_resp["value"][0]["pubkey"]
    return {
        "pool_id": pool_id,
        "base_vault": base_vault,
        "quote_vault": quote_vault,
    }


# ---------------------------------------------------------------------------
# Pool state from a tx's postTokenBalances
# ---------------------------------------------------------------------------


def pool_state_from_tx_meta(tx_meta: dict, pool: dict) -> dict | None:
    """Given a tx's meta + the pool info, derive the pool's (price, pool_sol)
    state at the moment AFTER the tx. Reads postTokenBalances and matches the
    pool's two vaults by their `owner` field (= pool_id).

    Returns None if either vault isn't present in postTokenBalances or the
    base balance is zero.

    NOTE: postTokenBalances entries identify the account by `accountIndex`
    into the tx's account_keys, but they also carry `mint` and `owner`. We
    match on `owner == pool_id` AND mint discrimination (WSOL = quote, other
    = base) which is robust without needing account_keys.
    """
    pool_id = pool["pool_id"]
    post = tx_meta.get("postTokenBalances") or []
    base_amt: int | None = None
    quote_amt: int | None = None
    for tb in post:
        if tb.get("owner") != pool_id:
            continue
        amt_str = (tb.get("uiTokenAmount") or {}).get("amount")
        if amt_str is None:
            continue
        try:
            amt = int(amt_str)
        except ValueError:
            continue
        if tb.get("mint") == WSOL_MINT:
            quote_amt = amt
        else:
            base_amt = amt
    if base_amt is None or quote_amt is None or base_amt == 0:
        return None
    pool_sol = quote_amt / SOL_DECIMAL_FACTOR
    price_sol = pool_sol / (base_amt / BASE_DECIMAL_FACTOR)
    return {"price_sol_per_token": price_sol, "pool_sol": pool_sol}


# ---------------------------------------------------------------------------
# Signature pagination
# ---------------------------------------------------------------------------


def get_signatures_paged(
    address: str,
    *,
    before: str | None = None,
    until: str | None = None,
    limit_per_page: int = 1000,
    max_pages: int = 50,
):
    """Generator yielding pages of signatures for `address`. Each yielded
    item is the raw list returned by `getSignaturesForAddress` (newest-first
    within the page). The caller is responsible for advancing the cursor
    via the page's last signature."""
    cursor = before
    for _ in range(max_pages):
        params = [address]
        opts = {"limit": limit_per_page, "commitment": "confirmed"}
        if cursor is not None:
            opts["before"] = cursor
        if until is not None:
            opts["until"] = until
        params.append(opts)
        sigs = rpc_call("getSignaturesForAddress", params)
        if not sigs:
            return
        yield sigs
        if len(sigs) < limit_per_page:
            return
        cursor = sigs[-1]["signature"]


# ---------------------------------------------------------------------------
# Transaction fetch
# ---------------------------------------------------------------------------


def get_transaction(signature: str) -> dict | None:
    """Fetch a confirmed transaction with JSON (not JsonParsed) encoding
    and v0 support. Returns None for not-found / dropped sigs (RPC returns
    null), the parsed object otherwise."""
    tx = rpc_call(
        "getTransaction",
        [
            signature,
            {
                "encoding": "json",
                "commitment": "confirmed",
                "maxSupportedTransactionVersion": 0,
            },
        ],
    )
    return tx
