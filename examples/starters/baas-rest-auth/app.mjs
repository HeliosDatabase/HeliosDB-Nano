// Zero-dependency Node 20+ BaaS demo against HeliosDB-Nano HTTP (:8080).
const BASE = process.env.HELIOS_URL ?? "http://127.0.0.1:8080";

async function jsonFetch(path, options = {}) {
  const res = await fetch(`${BASE}${path}`, options);
  const text = await res.text();
  if (!res.ok) {
    throw new Error(`${options.method ?? "GET"} ${path} -> ${res.status}: ${text}`);
  }
  return text ? JSON.parse(text) : null;
}

async function main() {
  const health = await jsonFetch("/health");
  console.log("Health:", health);

  const email = `builder_${Date.now()}@example.com`;
  const session = await jsonFetch("/auth/v1/signup", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ email, password: "correct-horse-battery" }),
  });
  const jwt = session.access_token;
  console.log("Signed up:", session.user?.email ?? email);

  const authHeaders = {
    "Content-Type": "application/json",
    Authorization: `Bearer ${jwt}`,
  };

  await jsonFetch("/rest/v1/notes", {
    method: "POST",
    headers: authHeaders,
    body: JSON.stringify({ title: "Single-binary BaaS works!", done: false }),
  });

  const rows = await jsonFetch("/rest/v1/notes?done=eq.false&order=id.desc", {
    headers: { Authorization: `Bearer ${jwt}` },
  });
  console.log("REST rows:", rows);

  const count = await jsonFetch("/rest/v1/rpc/open_note_count", {
    method: "POST",
    headers: authHeaders,
    body: "{}",
  });
  console.log("RPC open_note_count():", count);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
