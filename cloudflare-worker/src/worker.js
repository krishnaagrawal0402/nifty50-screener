const REALM = "Nifty Screener";
const COOKIE_NAME = "screener_session";
const SESSION_DAYS = 30;

const encoder = new TextEncoder();

function constantTimeEqual(a, b) {
  if (a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i++) diff |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return diff === 0;
}

async function sign(secret, payload) {
  const key = await crypto.subtle.importKey(
    "raw",
    encoder.encode(secret),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"],
  );
  const mac = await crypto.subtle.sign("HMAC", key, encoder.encode(payload));
  return [...new Uint8Array(mac)].map((b) => b.toString(16).padStart(2, "0")).join("");
}

async function issueToken(secret) {
  const expiry = String(Date.now() + SESSION_DAYS * 86400_000);
  return `${expiry}.${await sign(secret, expiry)}`;
}

async function tokenIsValid(secret, token) {
  if (!token) return false;
  const [expiry, mac] = token.split(".");
  if (!expiry || !mac || !/^\d+$/.test(expiry)) return false;
  if (Number(expiry) < Date.now()) return false;
  return constantTimeEqual(mac, await sign(secret, expiry));
}

function readCookie(request, name) {
  for (const pair of (request.headers.get("Cookie") || "").split(";")) {
    const index = pair.indexOf("=");
    if (index === -1) continue;
    if (pair.slice(0, index).trim() === name) return pair.slice(index + 1).trim();
  }
  return null;
}

function passwordFromBasicAuth(request) {
  const header = request.headers.get("Authorization") || "";
  if (!header.startsWith("Basic ")) return null;
  try {
    const decoded = atob(header.slice(6));
    const separator = decoded.indexOf(":");
    // The username is ignored; a single shared password is the whole scheme.
    return separator === -1 ? null : decoded.slice(separator + 1);
  } catch {
    return null;
  }
}

function proxyToCloudRun(request, origin) {
  const url = new URL(request.url);

  // Cloud Run routes by Host header and 404s anything it doesn't recognise, so a
  // plain proxied CNAME fails. Workers derive the subrequest Host from the URL,
  // so rewriting the hostname is what makes Cloud Run answer. Forwarding the
  // original Request keeps the Upgrade headers Streamlit's WebSocket needs.
  url.hostname = origin;
  return fetch(new Request(url, request));
}

export default {
  async fetch(request, env) {
    const secret = env.SCREENER_PASSWORD;

    // The origin lives in a Worker secret rather than in source: reaching it
    // directly bypasses the password check below, so publishing it in a public
    // repo would hand out an unauthenticated route to the app.
    const origin = env.CLOUD_RUN_ORIGIN;

    if (!secret || !origin) {
      return new Response("Auth is not configured on this Worker.", { status: 500 });
    }

    if (await tokenIsValid(secret, readCookie(request, COOKIE_NAME))) {
      return proxyToCloudRun(request, origin);
    }

    const supplied = passwordFromBasicAuth(request);
    if (supplied !== null && constantTimeEqual(supplied, secret)) {
      const upstream = await proxyToCloudRun(request, origin);

      // A 101 response carries a live socket that must be returned untouched.
      if (upstream.webSocket) return upstream;

      // Streamlit opens its WebSocket from JavaScript, and browsers do not
      // reliably attach Basic Auth credentials to that handshake. Cookies are
      // always sent, so trade the password for a signed session cookie here.
      const response = new Response(upstream.body, upstream);
      response.headers.append(
        "Set-Cookie",
        `${COOKIE_NAME}=${await issueToken(secret)}; Path=/; HttpOnly; Secure; ` +
          `SameSite=Lax; Max-Age=${SESSION_DAYS * 86400}`,
      );
      return response;
    }

    return new Response("Authentication required.", {
      status: 401,
      headers: { "WWW-Authenticate": `Basic realm="${REALM}", charset="UTF-8"` },
    });
  },
};
