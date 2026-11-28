"""Test identities come from repository declarations, never parameter values at runtime."""

import ast
import re
from functools import lru_cache
from itertools import product
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCENARIOS = ("backlog", "postgres", "nats", "before-commit", "after-commit", "shutdown",
             "assertion-failure", "cleanup-recovery")
ASSERTION_NODE = "tests/failures/assertion_case.py::test_intentional_assertion_failure"
SLUG = re.compile(r"[A-Za-z0-9_-]{1,100}\Z")
NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


def parameter_ids(decorator, constants):
    arguments = decorator.args
    values = arguments[1] if len(arguments) >= 2 else None
    if isinstance(values, ast.Name):
        values = constants.get(values.id)
    if not isinstance(values, ast.List | ast.Tuple):
        return ()
    ids = []
    for value in values.elts:
        if not (isinstance(value, ast.Call) and isinstance(value.func, ast.Attribute)
                and value.func.attr == "param"):
            return ()
        label = next((kw.value for kw in value.keywords if kw.arg == "id"), None)
        if not (isinstance(label, ast.Constant) and isinstance(label.value, str)
                and SLUG.fullmatch(label.value)):
            return ()
        ids.append(label.value)
    # The project uses explicit, distinct IDs within each parametrization.
    return ids if len(set(ids)) == len(ids) else ()


def pytest_methods(tree):
    constants = {node.targets[0].id: node.value for node in tree.body
                 if isinstance(node, ast.Assign) and len(node.targets) == 1
                 and isinstance(node.targets[0], ast.Name)}
    for node in tree.body:
        if not (isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
                and node.name.startswith("test_") and NAME.fullmatch(node.name)):
            continue
        dimensions = [parameter_ids(mark, constants) for mark in reversed(node.decorator_list)
                      if isinstance(mark, ast.Call) and isinstance(mark.func, ast.Attribute)
                      and mark.func.attr == "parametrize"]
        if dimensions:
            for labels in product(*dimensions):
                yield f"{node.name}[{'-'.join(labels)}]"
        else:
            yield node.name


@lru_cache(maxsize=2)
def test_ids(kind):
    if kind == "pytest":
        files = [*(ROOT / "tests").glob("test_*.py"), ROOT / "tests/failures/assertion_case.py"]
    else:
        files = sorted((ROOT / "supervisor_tests").glob("test_*.py"))
    ids = set()
    for path in files:
        if path.is_symlink() or not NAME.fullmatch(path.stem):
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"))
        if kind == "pytest":
            ids.update(f"{path.relative_to(ROOT).as_posix()}::{name}" for name in pytest_methods(tree))
        else:
            ids.update(f"{path.stem}.{node.name}.{method.name}" for node in tree.body
                       if isinstance(node, ast.ClassDef) and NAME.fullmatch(node.name)
                       for method in node.body if isinstance(method, ast.FunctionDef)
                       and method.name.startswith("test_") and NAME.fullmatch(method.name))
    return frozenset(ids)
