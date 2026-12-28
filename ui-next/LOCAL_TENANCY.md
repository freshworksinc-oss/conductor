# Local tenant dropdown (ui-next)

The tenant switcher needs **`TENANT_SELECTION: true`** in `public/context.js` and a **`/api/userinfo`** response with a `tenants` map.

## Recommended: Conductor server with `local` profile

From the repo root:

```bash
./gradlew :server:bootRun --args='--spring.profiles.active=local'
```

This enables:

- **`GET /api/userinfo`** — `UserInfoResource` (mock email + tenants)
- **`LocalTenantSeeder`** — sample workflow owned by `local-tenant`

In another terminal:

```bash
cd ui-next
pnpm dev
```

Open http://localhost:1234 — sidebar should show **Tenant** with `test_tenant1` and `local-tenant`.

Verify backend:

```bash
curl -s http://localhost:8080/api/userinfo | jq .
```

## Vite proxy

`pnpm dev` proxies `/api` to `http://localhost:8080` (override with `VITE_WF_SERVER` in `.env`).

If you see **ECONNREFUSED** in the Vite terminal, start the server first.

## Fallback without server (dev only)

With **`LOCAL_DEV_MOCK_USERINFO: true`** in `context.js`, **`pnpm dev`** uses mock tenants when `/api/userinfo` fails. Production builds ignore this flag.
