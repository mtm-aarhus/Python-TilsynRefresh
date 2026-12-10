"""Requests-only Visma Connect login for the PEZ robot."""

import base64
import binascii
import hashlib
import hmac
import re
import secrets
import time
from html.parser import HTMLParser
from urllib.parse import parse_qs, urljoin, urlsplit

import requests


PEZ = "https://pez.giantleap.net"
VISMA = "https://connect.visma.com"
CALLBACK = PEZ + "/login"
TOKEN_URL = VISMA + "/connect/token"
VISMA_CALLBACK = VISMA + "/connect/authorize/callback"
CLIENT_ID = "pez-main"
SCOPE = "openid email profile offline_access pez-api:web"
TIMEOUT = (10, 30)
CLIENT_NAVIGATION = re.compile(r"(?:window|document)\.location\b|\blocation\.(?:replace|assign)\s*\(")


class LoginError(Exception):
    """Error that can be displayed without exposing request data."""


def totp_key(secret):
    normalized = "".join(secret.split()).upper().rstrip("=")
    if not normalized:
        raise LoginError("The PEZ TOTP seed is empty.")
    try:
        return base64.b32decode(normalized + "=" * (-len(normalized) % 8))
    except binascii.Error:
        raise LoginError("The PEZ TOTP seed must be the Base32 setup key.") from None


def totp_at(key, timestamp):
    counter = (int(timestamp) // 30).to_bytes(8, "big")
    digest = hmac.digest(key, counter, "sha1")
    offset = digest[-1] & 15
    number = int.from_bytes(digest[offset:offset + 4], "big") & 0x7FFFFFFF
    return f"{number % 1_000_000:06d}"


def current_totp(key):
    now = time.time()
    remaining = 30 - now % 30
    if remaining < 5:
        time.sleep(remaining + 0.1)
        now = time.time()
    return totp_at(key, now)


class LoginForms(HTMLParser):
    def __init__(self):
        super().__init__()
        self.forms = []
        self.current = None
        self.refresh = None

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "form":
            self.current = (attrs, [])
            self.forms.append(self.current)
        elif tag == "input" and self.current is not None and "disabled" not in attrs:
            self.current[1].append(attrs)
        elif tag == "meta" and (attrs.get("http-equiv") or "").lower() == "refresh":
            self.refresh = attrs.get("content")

    def handle_endtag(self, tag):
        if tag == "form":
            self.current = None


def target(url):
    """Return the origin and path, without query or fragment."""
    parsed = urlsplit(url)
    if parsed.scheme != "https" or parsed.netloc not in (
        "connect.visma.com", "pez.giantleap.net"
    ):
        raise LoginError("Sign-in redirected outside the expected PEZ and Visma hosts.")
    return f"{parsed.scheme}://{parsed.netloc}{parsed.path}"


def send(session, method, url, stage, **kwargs):
    try:
        return session.request(method, url, timeout=TIMEOUT, allow_redirects=False, **kwargs)
    except requests.RequestException:
        raise LoginError(f"{stage} failed at the network layer.") from None


def json_response(response, stage):
    if response.status_code != 200:
        raise LoginError(f"{stage} returned HTTP {response.status_code}.")
    try:
        result = response.json()
    except ValueError:
        raise LoginError(f"{stage} returned invalid JSON.") from None
    if not isinstance(result, dict):
        raise LoginError(f"{stage} returned an unexpected JSON shape.")
    return result


def immediate_refresh(response):
    """Read an explicit zero-delay browser refresh redirect."""
    if response.status_code != 200:
        return None
    header = response.headers.get("Refresh")
    if not header:
        parser = LoginForms()
        parser.feed(response.text)
        header = parser.refresh
    match = re.fullmatch(r"\s*0(?:\.0+)?\s*;\s*url\s*=\s*(.+?)\s*", header or "", re.IGNORECASE)
    if match:
        return match.group(1).strip("'\"") or None
    return None


def follow_redirects(session, response):
    for _ in range(12):
        if response.status_code in (301, 302, 303, 307, 308):
            location = response.headers.get("Location")
            if not location:
                raise LoginError("A sign-in redirect had no destination.")
            if response.status_code in (307, 308) and response.request.method != "GET":
                raise LoginError("A sign-in form requested an unexpected POST redirect.")
        else:
            location = immediate_refresh(response)
            if not location:
                return response, None
        url = urljoin(response.url, location)
        destination = target(url)
        if destination == CALLBACK:
            return None, url
        if destination.startswith(PEZ + "/"):
            raise LoginError("Sign-in returned to an unexpected PEZ page.")
        response = send(session, "GET", url, "Sign-in redirect")
    raise LoginError("Sign-in exceeded the redirect limit.")


def continue_after_totp(session, response, authorize_params):
    """Follow Visma's server-supplied return URL for the observed JavaScript handoff."""
    landing = urlsplit(response.url)
    if (
        response.status_code != 200
        or not target(response.url).startswith(VISMA + "/")
        or not landing.path.endswith("/login")
        or not CLIENT_NAVIGATION.search(response.text)
    ):
        return response, None

    parser = LoginForms()
    parser.feed(response.text)
    if parser.forms:
        return response, None

    supplied = [
        value
        for key, values in parse_qs(landing.query, keep_blank_values=True).items()
        if key.lower() == "returnurl"
        for value in values
    ]
    if len(supplied) != 1 or not supplied[0]:
        return response, None
    destination = urljoin(response.url, supplied[0])
    if target(destination) != VISMA_CALLBACK:
        raise LoginError("The post-TOTP return URL did not point to Visma's authorization callback.")
    parameters = parse_qs(urlsplit(destination).query, keep_blank_values=True)
    binding = ("client_id", "redirect_uri", "response_type", "state", "code_challenge", "code_challenge_method")
    if any(parameters.get(key) != [authorize_params[key]] for key in binding):
        raise LoginError("The post-TOTP return URL did not match this PKCE sign-in.")

    continuation = send(
        session, "GET", destination, "Visma post-TOTP continuation",
        headers={"Referer": response.url},
    )
    return follow_redirects(session, continuation)


def read_form(response, path, required_fields):
    if response.status_code != 200:
        raise LoginError(f"Loading {path} returned HTTP {response.status_code}.")
    parser = LoginForms()
    parser.feed(response.text)
    for attrs, inputs in parser.forms:
        action = urljoin(response.url, attrs.get("action") or response.url)
        if target(action) != VISMA + path or (attrs.get("method") or "").lower() != "post":
            continue
        fields = {item.get("name") for item in inputs}
        hidden = [
            (item["name"], item.get("value") or "")
            for item in inputs
            if item.get("name") and (item.get("type") or "").lower() == "hidden"
        ]
        if required_fields <= fields and dict(hidden).get("__RequestVerificationToken"):
            return action, hidden
    raise LoginError(f"The expected Visma form for {path} was unavailable.")


def submit_form(session, response, path, supplied_fields):
    action, hidden = read_form(response, path, set(supplied_fields))
    data = [(name, value) for name, value in hidden if name not in supplied_fields]
    data.extend(supplied_fields.items())
    return send(
        session, "POST", action, path,
        data=data, headers={"Origin": VISMA, "Referer": response.url},
    )


def exchange_code(session, callback, state, verifier):
    parameters = parse_qs(urlsplit(callback).query)
    if parameters.get("state") != [state]:
        raise LoginError("The OAuth callback state did not match this sign-in.")
    codes = parameters.get("code", [])
    if len(codes) != 1 or parameters.get("error"):
        raise LoginError("The OAuth callback did not contain a usable authorization code.")
    response = send(
        session, "POST", TOKEN_URL, "Token exchange",
        data={
            "grant_type": "authorization_code",
            "redirect_uri": CALLBACK,
            "code": codes[0],
            "code_verifier": verifier,
            "client_id": CLIENT_ID,
        },
        headers={"Accept": "application/json", "Origin": PEZ},
    )
    return require_access_token(json_response(response, "Token exchange"))


def require_access_token(tokens):
    if not isinstance(tokens, dict) or not isinstance(tokens.get("access_token"), str) or not tokens["access_token"]:
        raise LoginError("The token response had no access token.")
    return tokens


def stopped_at(response, stage):
    """Describe the final page without emitting its URL or HTML."""
    parser = LoginForms()
    parser.feed(response.text)
    field_names = {
        field.get("name") for _, fields in parser.forms for field in fields
    }
    if "AuthCode" in field_names:
        page = "authenticator-code form displayed"
    elif "Password" in field_names:
        page = "password form displayed"
    elif re.search(r"navigator\.credentials|webauthn|passkey", response.text, re.IGNORECASE):
        page = "passkey-related markup detected"
    elif parser.forms:
        page = "another form displayed"
    else:
        page = "no sign-in form detected"
    if CLIENT_NAVIGATION.search(response.text):
        page += ", client-side navigation code detected"
    return LoginError(
        f"No OAuth callback {stage} (HTTP {response.status_code}, {page})."
    )


def login(session: requests.Session, username: str, password: str, totp_secret: str) -> str:
    """Sign in with the robot credentials and return an access token."""
    key = totp_key(totp_secret)
    page = send(session, "GET", CALLBACK, "PEZ login page", params={"redirect": "/overview"})
    if page.status_code != 200:
        raise LoginError(f"PEZ login page returned HTTP {page.status_code}.")
    kickoff = send(
        session, "POST", PEZ + "/rest/public/initiate-login", "PEZ login initiation",
        json={"username": username}, headers={"Origin": PEZ, "Referer": page.url},
    )
    if json_response(kickoff, "PEZ login initiation").get("redirectToVc") is not True:
        raise LoginError("PEZ did not select the Visma Connect login flow.")

    state = secrets.token_urlsafe(24)
    verifier = secrets.token_urlsafe(48)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("ascii")).digest())
    authorize_params = {
        "client_id": CLIENT_ID,
        "redirect_uri": CALLBACK,
        "response_type": "code",
        "scope": SCOPE,
        "state": state,
        "code_challenge": challenge.decode("ascii").rstrip("="),
        "code_challenge_method": "S256",
        "login_hint": username,
    }
    authorize = send(
        session, "GET", VISMA + "/connect/authorize", "Visma authorization",
        params=authorize_params,
    )
    response, callback = follow_redirects(session, authorize)
    stage = "after authorization"
    if callback is None:
        if target(response.url) != VISMA + "/password":
            raise stopped_at(response, stage)
        submitted = submit_form(
            session, response, "/password", {"Username": username, "Password": password}
        )
        response, callback = follow_redirects(session, submitted)
        stage = "after password submission"

    if callback is None and target(response.url) == VISMA + "/totp":
        if response.status_code != 200:
            raise LoginError(f"Loading /totp returned HTTP {response.status_code}.")
        code = current_totp(key)
        submitted = submit_form(session, response, "/totp/auth", {"AuthCode": code})
        response, callback = follow_redirects(session, submitted)
        stage = "after TOTP submission"
        if callback is None:
            response, callback = continue_after_totp(session, response, authorize_params)

    if callback is None:
        raise stopped_at(response, stage)
    return exchange_code(session, callback, state, verifier)["access_token"]
