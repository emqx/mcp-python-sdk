"""
FastMCP Echo Server

To use the same username as your MCP client, run:
MQTT_USERNAME=<username> uv run mcp run --transport mqtt examples/fastmcp/mqtt_simple_echo.py
"""

import os
import secrets

from mcp.server.fastmcp import FastMCP

# broker.emqx.io gives each username its own topic space. Use the same username for
# the MCP server and client: set MQTT_USERNAME to the username the other one prints.
USERNAME = os.environ.get("MQTT_USERNAME") or f"emqx-{secrets.token_hex(8)}"
print(f"Username: {USERNAME}")

# Create server
mcp = FastMCP(
    "demo_server/echo",
    log_level="DEBUG",
    mqtt_server_description="A simple FastMCP server that echoes back the input text.",
    mqtt_options={
        "host": "broker.emqx.io",
        "username": USERNAME,
    },
)

@mcp.tool()
def echo(text: str) -> str:
    """Echo the input text"""
    return text
