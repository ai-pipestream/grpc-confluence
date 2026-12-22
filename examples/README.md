# Client examples

Runnable clients for the Confluence gRPC proxy, one per language. Each
example lists spaces, streams the page list and fetches one page with a
body format. Crawls and change streams go through the connector
platform's core (`EntityService.StartExtract`, `ConnectorService`), not
these per-rpc calls.

| Directory | Language | Stubs come from |
|---|---|---|
| [`python/`](python/) | Python 3.10+ | `grpcio-tools` codegen (`generate.sh`) |
| [`go/`](go/) | Go 1.26+ | `buf generate` managed mode (`generate.sh`) |
| [`java/`](java/) | Java 21+ | the repo's own `grpc-confluence-api` jars |

The Python directory also drives the **MCP endpoint** (`mcp_example.py`,
stdlib only - no MCP SDK needed).

## Prerequisites

A running proxy. From the repo root:

```bash
export CONFLUENCE_BASE_URL=https://example.atlassian.net/wiki
export CONFLUENCE_EMAIL=bot@example.com
export CONFLUENCE_API_TOKEN=...
export GRPC_SECURITY=plaintext               # both on this machine: no TLS and no tokens
./gradlew :grpc-confluence-service:run       # gRPC on :9095
./gradlew :grpc-confluence-mcp:run           # MCP on :8090 (optional)
```

Every example takes the target from `CONFLUENCE_GRPC_TARGET`
(default `localhost:9095`); the MCP example uses `MCP_URL`
(default `http://localhost:8090/mcp`). The examples are read-only and call
without TLS or a token. A proxy anywhere else runs under TLS: use the TLS
credentials of your gRPC library with the deployment's authority, and send
`authorization: Bearer <token>` on each call.

The server exposes gRPC reflection, so `grpcurl` works without any
codegen at all:

```bash
grpcurl -plaintext localhost:9095 list
grpcurl -plaintext -d '{"limit": 3}' localhost:9095 \
  ai.pipestream.confluence.v1.ConfluenceService/StreamSpaces
```
