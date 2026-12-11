"""A caller's session reaches the same routes as standalone SQLLoad: one route table per warehouse, which the session path never re-models."""

from __future__ import annotations

import re

from fensu import AnalyzerId, Family, Fault, File, RuleContext, rule

CAPABILITY: re.Pattern[str] = re.compile(r"\bWriterAccepts\s*\{")
NOT_BUILT: re.Pattern[str] = re.compile(r"(?:\bstruct|\bimpl|->)\s*[\w:]*$")
LOAD_METHOD: re.Pattern[str] = re.compile(
    r"\.load_method\b|\bload_method\s*:|\b(?:MotherDuck)?LoadMethod\b"
)
STRING: re.Pattern[str] = re.compile(r'"(?:\\.|[^"\\])*"')
COMMENT: str = "//"
PRODUCT_ROOT: str = "crates/sqlload/src/"
SESSION_ROOT: str = "crates/sqlload/src/adapters/session/"
TABLE_FILE: str = "crates/sqlload/src/adapters/dispatch/main/route/writer_accepts.rs"
WAREHOUSE_TABLE_FILE: str = "_writer_accepts.rs"
TESTS: str = "tests"


def _product_lines(file: File, ctx: RuleContext, root: str) -> list[tuple[int, str]]:
    """The code of each line of a non-test product file under `root`, without comments or string contents."""
    path: str = file.path.value
    parts: list[str] = path.split("/")
    if not path.startswith(root) or TESTS in parts or parts[-1] == f"{TESTS}.rs":
        return []
    return [
        (number, STRING.sub('""', line.split(COMMENT, 1)[0]))
        for number, line in enumerate(ctx.source.splitlines(), start=1)
    ]


@rule(
    code="XSL004",
    family=Family.CUSTOM,
    slug="route-capability-outside-route-table",
    message="what a destination accepts is decided only in its writer_accepts route table",
    remediation=(
        "Build WriterAccepts only in adapters/dispatch/main/route/writer_accepts.rs or a"
        " warehouse's _writer_accepts.rs, so a caller's session and standalone SQLLoad read one"
        " route table; a route a session cannot take goes in UNSUPPORTED_ROUTES with its reason."
    ),
    analyzers=(AnalyzerId.RUST,),
)
def route_capability_outside_route_table(*, file: File, ctx: RuleContext) -> list[Fault]:
    path: str = file.path.value
    if path == TABLE_FILE or path.endswith(f"/{WAREHOUSE_TABLE_FILE}"):
        return []
    return [
        ctx.fault_for(path=ctx.path, line=number, column=found.start() + 1)
        for number, code in _product_lines(file, ctx, PRODUCT_ROOT)
        for found in CAPABILITY.finditer(code)
        if not NOT_BUILT.search(code[: found.start()])
    ]


@rule(
    code="XSL005",
    family=Family.CUSTOM,
    slug="session-reads-load-method",
    message="a caller's session must not choose a route from load_method itself",
    remediation=(
        "Pass the connection's options to the warehouse's own destination, which parses"
        " load_method and picks its stage, instead of reading LoadMethod in adapters/session."
    ),
    analyzers=(AnalyzerId.RUST,),
)
def session_reads_load_method(*, file: File, ctx: RuleContext) -> list[Fault]:
    return [
        ctx.fault_for(path=ctx.path, line=number, column=found.start() + 1)
        for number, code in _product_lines(file, ctx, SESSION_ROOT)
        for found in LOAD_METHOD.finditer(code)
    ]
