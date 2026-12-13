"""A scoped MCP client for the official Apache Doris MCP server.

The server runs as a local stdio subprocess through an explicit release-label
parsing compatibility launcher. Only four discovered read-only tools are offered
to the notebook's model, with a fixed workshop table and bounded queries.
Importing this module or constructing MCPConfig performs no I/O.
"""
from __future__ import annotations

import asyncio
import json
import re
import sys
import tempfile
from contextlib import asynccontextmanager
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from importlib import metadata
from pathlib import Path
from typing import Any

TABLES_TOOL = "doris_catalog_list_tables"
SCHEMA_TOOL = "doris_catalog_get_table_context"
QUERY_TOOL = "doris_query_execute_query"
EXPLAIN_TOOL = "doris_query_explain_query"
ALLOWED_TOOLS = frozenset({TABLES_TOOL, SCHEMA_TOOL, QUERY_TOOL, EXPLAIN_TOOL})
MAX_ROWS = 100
TIMEOUT_MS = 30_000
CALL_TIMEOUT = 75
MAX_RESULT_CHARS = 150_000
PINNED_VERSIONS = {"doris-mcp-server": "1.0.0", "mcp": "2.0.1",
                   "openai": "3.68.0", "sqlglot": "30.40.0",
                   "gradio": "6.33.0", "python-dotenv": "1.2.4"}


class DorisMCPError(RuntimeError):
    """A useful bridge failure without credentials or raw transport tracebacks."""


def dependency_versions():
    """Inspect installed package metadata without starting a server or network."""
    result = {"python": sys.version.split()[0], "executable": sys.executable}
    for package in PINNED_VERSIONS:
        try:
            result[package] = metadata.version(package)
        except metadata.PackageNotFoundError:
            result[package] = "NOT_INSTALLED"
    return result


def check_dependencies():
    versions = dependency_versions()
    wrong = [f"{name}=={wanted} (found {versions[name]})"
             for name, wanted in PINNED_VERSIONS.items() if versions[name] != wanted]
    if sys.version_info < (3, 12) or wrong:
        raise DorisMCPError(
            "Notebook 05c needs Python 3.12+ and its dedicated .venv-doris-mcp. "
            "Install doris_mcp_lab/requirements.txt into the selected kernel. "
            + "; ".join(wrong)
        )
    return versions


@dataclass(frozen=True, kw_only=True)
class MCPConfig:
    port: int
    user: str
    password: str = field(repr=False)
    database: str
    host: str = "127.0.0.1"
    catalog: str = "lake"
    table: str = "ticket_events"

    def __post_init__(self):
        if self.host not in {"127.0.0.1", "localhost", "::1"}:
            raise ValueError("This notebook connects only to the local Doris host.")
        if type(self.port) is not int or not 1 <= self.port <= 65535:
            raise ValueError("The Doris MySQL host port must be an integer from 1 to 65535.")
        for name in ("user", "catalog", "database", "table"):
            if not isinstance(getattr(self, name), str) or not re.fullmatch(
                    r"[A-Za-z_][A-Za-z0-9_]{0,63}", getattr(self, name)):
                raise ValueError(f"{name} must be a simple workshop identifier.")
        if self.user.lower() in {"root", "admin"}:
            raise ValueError("Create a dedicated table-scoped read-only Doris account first.")
        if not isinstance(self.password, str) or not self.password:
            raise ValueError("The workshop read-only account must have a password.")

    @property
    def qualified_table(self):
        return f"`{self.catalog}`.`{self.database}`.`{self.table}`"

    def public_context(self):
        return {name: getattr(self, name) for name in ("host", "port", "catalog", "database", "table")}


def redact(value, config):
    if isinstance(value, str):
        value = value.replace(config.password, "[REDACTED]")
        value = re.sub(r"\bsk-[A-Za-z0-9_-]{8,}\b", "[REDACTED]", value)
        return re.sub(r"\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b", "[REDACTED JWT]", value)
    if isinstance(value, dict):
        return {str(key): redact(item, config) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [redact(item, config) for item in value]
    return value


def server_parameters(config):
    """Launch the official server with the reviewed version-label adapter."""
    from mcp import StdioServerParameters
    from mcp.client.stdio import get_default_environment

    env = get_default_environment()
    env.pop("OPENAI_API_KEY", None)
    env.update(
        # DorisConfig otherwise auto-loads the notebook's .env from its cwd.
        # All MCP settings are explicit below; the OpenAI key stays in Python.
        PYTHON_DOTENV_DISABLED="1",
        DORIS_HOST=config.host, DORIS_PORT=str(config.port), DORIS_USER=config.user,
        DORIS_PASSWORD=config.password,
        # MySQL startup needs an internal database; every tool supplies the
        # external catalog and per-run namespace explicitly afterwards.
        DORIS_DATABASE="information_schema", MCP_TOOL_EXPOSURE_MODE="flat",
        MCP_ADMIN_DOMAIN_ENABLED="false", ENABLE_SECURITY_CHECK="true",
        MAX_RESULT_ROWS=str(MAX_ROWS), DEFAULT_RESULT_ROWS=str(MAX_ROWS),
        MAX_RESULT_BYTES="65536", MAX_RESPONSE_CONTENT_SIZE="65536",
        QUERY_TIMEOUT="30", ADBC_DEFAULT_MAX_ROWS=str(MAX_ROWS), ADBC_DEFAULT_TIMEOUT="30",
        ENABLE_QUERY_CACHE="false", LOG_LEVEL="ERROR",
        ENABLE_AUDIT="false", PYTHONUTF8="1", PYTHONIOENCODING="utf-8",
    )
    return StdioServerParameters(command=sys.executable,
                                 args=[str(Path(__file__).with_name("server_launcher.py").resolve()),
                                       "--transport", "stdio"],
                                 env=env, encoding="utf-8")


def _compatibility_metadata(parameters, server_info):
    """Describe the actual launch path; a fixture must not claim this patch."""
    launcher = str(Path(__file__).with_name("server_launcher.py").resolve())
    if (parameters.command != sys.executable
            or parameters.args != [launcher, "--transport", "stdio"]
            or server_info.get("name") != "doris-mcp-server"):
        return {"status": "NOT_APPLIED", "reason": "This session did not use the official-server compatibility launcher."}
    from doris_mcp_lab.server_launcher import COMPATIBILITY_ID, SERVER_VERSION
    return {"status": "ACTIVE", "id": COMPATIBILITY_ID,
            "official_package": "doris-mcp-server", "package_version": SERVER_VERSION,
            "scope": "Accept the literal -release build label in the native version parser; preserve raw and numeric versions."}


def validate_sql(sql, config):
    """Accept one simple SELECT that actually reads this run's physical table.

    This is an extra workshop scope check. The official server still applies its
    own read-only SQL guard and Doris still enforces the account's SELECT grant.
    The original SQL and parameters, never the parser's rewrite, go to MCP.
    """
    if not isinstance(sql, str) or not sql.strip() or len(sql) > 16_000:
        raise ValueError("Provide a SELECT statement of at most 16000 characters.")
    import sqlglot
    from sqlglot import exp

    # PyMySQL named bindings are not MySQL grammar. Mask them only for AST
    # validation; the original bound statement remains unchanged for execution.
    parser_sql = re.sub(r"%\([A-Za-z_][A-Za-z0-9_]{0,63}\)s", "NULL", sql)
    try:
        statements = sqlglot.parse(parser_sql, read="mysql")
    except sqlglot.errors.ParseError:
        raise ValueError("Use a simple MySQL-compatible SELECT over the workshop table.") from None
    if len(statements) != 1 or not isinstance(statements[0], exp.Select):
        raise ValueError("Only one SELECT statement is allowed in this notebook.")
    statement = statements[0]
    tables = list(statement.find_all(exp.Table))
    if (len(tables) != 1 or len(list(statement.find_all(exp.Select))) != 1
            or statement.args.get("with_") or any(statement.find(kind) is not None
            for kind in (exp.Into, exp.Lock, exp.Anonymous, exp.Subquery))):
        raise ValueError("Use one table without CTEs, subqueries, locks, output files or unknown SQL functions.")
    table = tables[0]
    if (not isinstance(table.this, exp.Identifier) or table.name != config.table
            or table.db not in {"", config.database}
            or table.catalog not in {"", config.catalog}):
        raise ValueError("The SQL must read only the configured workshop table.")
    if not any(any(isinstance(node, (exp.Column, exp.Star, exp.AggFunc))
                   for node in projection.walk()) for projection in statement.expressions):
        raise ValueError("Select table columns or an aggregate; literal-only projections are not data evidence.")
    return sql.strip()


def _decode_protocol_result(result, config):
    payload = result.structured_content
    if not isinstance(payload, dict):
        parts = [part.text for part in result.content if getattr(part, "type", None) == "text"]
        try:
            payload = json.loads("\n".join(parts))
        except (ValueError, TypeError):
            if result.is_error:
                return {"mode": "error", "error": " ".join(parts)[:1500]}, True
            raise DorisMCPError("The official MCP server omitted its structured result.") from None
    if not isinstance(payload, dict) or len(json.dumps(payload, ensure_ascii=False)) > MAX_RESULT_CHARS:
        raise DorisMCPError("The MCP result is malformed or exceeds the notebook evidence limit.")
    return redact(payload, config), bool(result.is_error or payload.get("mode") == "error")


class DorisMCPConnection:
    def __init__(self, config, session, initialized, tools):
        self.config, self.session = config, session
        self.server_info = initialized.server_info.model_dump(mode="json", exclude_none=True)
        self.protocol_version = initialized.protocol_version
        self.server_compatibility = {"status": "NOT_APPLIED", "reason": "Launch path not recorded."}
        self.all_tool_names = sorted(tool.name for tool in tools)
        self.tools = [tool for tool in tools if tool.name in ALLOWED_TOOLS]
        self._by_name = {tool.name: tool for tool in self.tools}
        if set(self._by_name) != ALLOWED_TOOLS:
            raise DorisMCPError("The official server did not expose the four expected flat tools. Check the pinned server version.")

    def _arguments(self, name, arguments):
        if name not in self._by_name:
            raise ValueError("This notebook exposes only table discovery, schema, SELECT and EXPLAIN tools.")
        if not isinstance(arguments, dict):
            raise ValueError("Tool arguments must be a JSON object.")
        args = dict(arguments)
        for key in ("catalog", "database"):
            if key in args and args[key] != getattr(self.config, key):
                raise ValueError("The tool must use this run's configured catalog and database.")
            args[key] = getattr(self.config, key)
        if name == SCHEMA_TOOL:
            if args.get("table", self.config.table) != self.config.table:
                raise ValueError("Read the schema of the configured workshop table only.")
            args["table"] = self.config.table
            args.setdefault("sections", ["schema"])
        elif name == TABLES_TOOL:
            if args.get("pattern", self.config.table) != self.config.table or args.get("page"):
                raise ValueError("List only this run's workshop table.")
            args["pattern"] = self.config.table
        else:
            args["sql"] = validate_sql(args.get("sql"), self.config)
            if name == QUERY_TOOL:
                rows, timeout = args.get("max_rows", MAX_ROWS), args.get("timeout_ms", TIMEOUT_MS)
                if type(rows) is not int or not 1 <= rows <= MAX_ROWS:
                    raise ValueError("max_rows must be between 1 and 100.")
                if type(timeout) is not int or not 1 <= timeout <= TIMEOUT_MS:
                    raise ValueError("timeout_ms must be between 1 and 30000.")
                args.update(max_rows=rows, timeout_ms=timeout)
        from jsonschema import validate, ValidationError
        try:
            validate(args, self._by_name[name].input_schema)
        except ValidationError:
            raise ValueError("Arguments do not match the live MCP tool's discovered input schema.") from None
        return args

    async def call_tool(self, name, arguments):
        args = self._arguments(name, arguments)
        async with asyncio.timeout(CALL_TIMEOUT):
            response = await self.session.call_tool(name, arguments=args)
        payload, error = _decode_protocol_result(response, self.config)
        child = payload.get("data") if not error else None
        if not error and (payload.get("mode") != "result" or not isinstance(child, dict)
                          or child.get("status") not in {"success", "partial"}
                          or not isinstance(child.get("data"), dict)):
            raise DorisMCPError("The official MCP server returned an unexpected execution envelope.")
        data = child["data"] if child else {"error": payload.get("error", "The official MCP tool failed.")}
        status = child["status"] if child else "error"
        warnings = list(payload.get("warnings", []))
        if child:
            warnings += child.get("warnings", [])
        query_evidence = False
        if name == QUERY_TOOL and not error:
            rows = data.get("rows")
            if (not isinstance(rows, list) or len(rows) > args["max_rows"]
                    or any(not isinstance(row, dict) for row in rows)
                    or type(data.get("row_count")) is not int or data["row_count"] != len(rows)
                    or not isinstance(data.get("columns"), list)
                    or type(data.get("truncated")) is not bool):
                raise DorisMCPError("MCP returned malformed query rows or inconsistent row counts.")
            query_evidence = (status == "success" and not data["truncated"]
                              and not payload.get("metadata", {}).get("truncated", False)
                              and not child.get("metadata", {}).get("truncated", False))
        return {"tool": name, "arguments": redact(args, self.config), "status": status,
                "data": data, "is_error": error, "query_evidence": query_evidence,
                "warnings": warnings, "protocol_result": payload}

    async def schema(self):
        return await self.call_tool(SCHEMA_TOOL, {"sections": ["schema"]})

    async def query(self, sql, parameters=None):
        args = {"sql": sql}
        if parameters is not None:
            args["parameters"] = parameters
        return await self.call_tool(QUERY_TOOL, args)


def _leaf_error(exc):
    children = getattr(exc, "exceptions", ())
    return _leaf_error(children[0]) if children else str(exc)


@asynccontextmanager
async def connect(config):
    """Initialize and close an official stdio server; temporary logs stay local."""
    if not isinstance(config, MCPConfig):
        raise TypeError("Use MCPConfig from the prepared read-only workshop account.")
    from mcp import ClientSession
    from mcp.types import PaginatedRequestParams
    from mcp.client.stdio import stdio_client

    with tempfile.TemporaryDirectory(prefix="doris-mcp-") as folder:
        # Official server writes local logs and loads .env relative to cwd. An
        # isolated temporary cwd prevents unrelated project config/keys leaking
        # into the child and removes query logs when the session ends.
        params = server_parameters(config)
        params.cwd = folder
        params.env["LOG_FILE_PATH"] = str(Path(folder) / "server.log")
        with tempfile.TemporaryFile(mode="w+", encoding="utf-8") as stderr:
            initialized_ok = False
            try:
                async with stdio_client(params, errlog=stderr) as (read, write):
                    async with ClientSession(read, write, read_timeout_seconds=CALL_TIMEOUT) as session:
                        async with asyncio.timeout(CALL_TIMEOUT):
                            initialized = await session.initialize()
                            tools, cursor = [], None
                            for _ in range(10):
                                listing = await session.list_tools(params=PaginatedRequestParams(cursor=cursor) if cursor else None)
                                tools.extend(listing.tools)
                                cursor = listing.next_cursor
                                if not cursor:
                                    break
                            else:
                                raise DorisMCPError("MCP tool discovery exceeded the pagination limit.")
                        connection = DorisMCPConnection(config, session, initialized, tools)
                        connection.server_compatibility = _compatibility_metadata(params, connection.server_info)
                        initialized_ok = True
                        yield connection
            except (ValueError, TypeError, DorisMCPError):
                raise
            except Exception as exc:
                stderr.seek(0)
                detail = stderr.read()[-1500:]
                for log in sorted(Path(folder).rglob("*.log"))[-2:]:
                    detail += "\n" + log.read_text(encoding="utf-8", errors="replace")[-1500:]
                message = redact(_leaf_error(exc), config)
                detail = redact(detail, config)
                context = ("Official Doris MCP session failed after initialization. " if initialized_ok else
                           "Official Doris MCP connection failed. Check Doris readiness, the selected kernel's "
                           "requirements, and the table-scoped read-only account. ")
                raise DorisMCPError(context + message + "\n" + detail) from None


async def inspect_server(config):
    """Show actual protocol discovery and schema without making any LLM call."""
    async with connect(config) as connection:
        schema = await connection.schema()
        if schema["is_error"] or schema.get("data", {}).get("schema", {}).get("status") != "success":
            evidence = {"server": connection.server_info,
                        "server_compatibility": connection.server_compatibility,
                        "tool": schema.get("tool"), "arguments": schema.get("arguments"),
                        "protocol_result": schema.get("protocol_result")}
            detail = json.dumps(redact(evidence, config), ensure_ascii=False)[:6000]
            raise DorisMCPError("MCP connected, but the workshop table schema could not be read. "
                                "Sanitized MCP evidence: " + detail)
        return {"status": "MCP_CONNECTED", "server": connection.server_info,
                "protocol_version": connection.protocol_version, "transport": "stdio",
                "server_compatibility": connection.server_compatibility,
                "configuration": config.public_context(),
                "all_tool_names": connection.all_tool_names,
                "selected_tools": [{"name": tool.name, "description": tool.description,
                                    "input_schema": tool.input_schema} for tool in connection.tools],
                "table_context": schema}


def _run_new_loop(factory):
    if sys.platform == "win32":
        with asyncio.Runner(loop_factory=asyncio.ProactorEventLoop) as runner:
            return runner.run(factory())
    return asyncio.run(factory())


def _run_sync(factory):
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return _run_new_loop(factory)
    with ThreadPoolExecutor(max_workers=1, thread_name_prefix="doris-mcp") as executor:
        return executor.submit(_run_new_loop, factory).result()


def inspect_server_sync(config):
    """Notebook-safe discovery, also on Windows Jupyter Selector loops."""
    return _run_sync(lambda: inspect_server(config))


def query_sync(config, sql, parameters=None):
    """Run one visible SELECT through a real official-server MCP session."""
    async def run():
        async with connect(config) as connection:
            return await connection.query(sql, parameters)
    return _run_sync(run)
