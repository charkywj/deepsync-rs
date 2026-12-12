"""Configuration management for mcp-deepsync."""

from __future__ import annotations

import argparse
import sys

from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """MCP server settings, loaded from environment variables."""

    deepsync_api_url: str = "http://localhost:8080/api/v1"
    deepsync_api_timeout: float = 30.0
    deepsync_long_timeout: float = 300.0


def parse_settings() -> Settings:
    """Parse settings from CLI args + environment variables.

    CLI --api-url takes precedence over env DEEPSYNC_API_URL.
    """
    parser = argparse.ArgumentParser(description="MCP server for rust-deepsync")
    parser.add_argument("--api-url", type=str, default=None, help="rust-deepsync Web API base URL")
    args, _ = parser.parse_known_args(sys.argv[1:])

    overrides = {}
    if args.api_url:
        overrides["deepsync_api_url"] = args.api_url

    return Settings(**overrides)
