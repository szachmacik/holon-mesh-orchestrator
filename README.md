# holon-mesh-orchestrator

Smart router and coordinator for the HOLON Mesh (HTTP + WebSocket on `/ws`).

## Configuration

| Variable | Required | Notes |
| --- | --- | --- |
| `MESH_TOKEN` | **Yes** | Shared secret. Required for `POST /api/mesh/signal`, `POST /api/mesh/broadcast` (`Authorization: Bearer <MESH_TOKEN>`) and for node `REGISTER` over `/ws` (`token` field). If it is unset, both POST endpoints return `503` and route nothing, and every `REGISTER` is rejected, so no node can join. There is no default value. |
| `PORT`, `SUPABASE_URL`, `SUPABASE_KEY`, `CORS_ORIGIN` | No | See `index.js`. |

GET endpoints (`/health`, `/api/mesh/nodes`, `/api/mesh/routes`, `/api/mesh/signals`) stay unauthenticated.

## Usage

```sh
MESH_TOKEN=... PORT=3001 npm start
```
