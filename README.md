# mcp_proxy

A lightweight, zero-dependency Python script that bridges a **remote MCP server** (using the Server-Sent Events transport) to the **local stdio transport** expected by MCP clients such as [Claude Desktop](https://claude.ai/download) and [Claude Code](https://claude.ai/claude-code).

## How it works

```
MCP Client (stdio)  <-->  mcp_proxy.py  <-->  Remote MCP Server (SSE)
```

1. The proxy opens a persistent SSE connection to the remote server.
2. When the server sends an `endpoint` event, the proxy records the POST URL for that session.
3. JSON-RPC messages arriving on **stdin** are forwarded via HTTP POST to that endpoint.
4. JSON-RPC responses arriving over SSE are written to **stdout**.
5. If the SSE connection drops, the proxy reconnects automatically and resumes with the new session.

## Requirements

- Python 3.7+ (standard library only — no `pip install` needed)

## Usage

```bash
python mcp_proxy.py <SSE_URL> [options]
```

### Arguments

| Argument | Description |
|---|---|
| `SSE_URL` | Full URL of the remote MCP SSE endpoint, e.g. `http://host:8080/sse` |
| `--log PATH` | Log file path. Defaults to `mcp_proxy_<pid>.log` next to the script. Use `-` to log to stderr. |
| `--timeout SECONDS` | Seconds to wait for the initial endpoint event and per-reconnect waits. Default: `10` |
| `--reconnect-delay SECONDS` | Seconds between SSE reconnect attempts. Default: `1` |

### Examples

```bash
# Basic usage
python mcp_proxy.py http://myserver:8080/sse

# Log to stderr (useful for debugging)
python mcp_proxy.py http://myserver:8080/sse --log -

# Custom log path and longer timeout
python mcp_proxy.py http://myserver:8080/sse --log /tmp/proxy.log --timeout 20
```

## Configuring Claude Desktop / Claude Code

Add one entry per remote MCP server to your `claude_desktop_config.json`
or `.claude/settings.json`. Each entry runs its own proxy process — they are
fully independent and can point to different remote servers.

```json
{
  "mcpServers": {
    "server-a": {
      "type": "stdio",
      "command": "python",
      "args": [
        "/path/to/mcp_proxy/mcp_proxy.py",
        "http://host-a:8080/sse"
      ],
      "env": {}
    },
    "server-b": {
      "type": "stdio",
      "command": "python",
      "args": [
        "/path/to/mcp_proxy/mcp_proxy.py",
        "http://host-b:8080/sse"
      ],
      "env": {}
    }
  }
}
```

> **Windows paths** must use double backslashes or a raw string:
> `"C:\\Users\\you\\mcp_proxy\\mcp_proxy.py"`

## Log files

Each proxy instance writes to its own log file (`mcp_proxy_<pid>.log`) so concurrent instances never overwrite each other. Old log files can be deleted freely — they are not rotated automatically.

## License

MIT — see [LICENSE](LICENSE).
