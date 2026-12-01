"""Garante as fronteiras de dependência entre pacotes definidas no SDD (§4.2)."""

import ast
from pathlib import Path

import pytest

PACKAGE_ROOT = Path(__file__).resolve().parents[2] / "src" / "finflow"

ALLOWED_DEPENDENCIES: dict[str, frozenset[str]] = {
    "common": frozenset(),
    "contracts": frozenset({"common"}),
    "ops": frozenset({"common"}),
    "extract": frozenset({"common", "ops"}),
    "profiling": frozenset({"common", "contracts", "extract"}),
    "spark": frozenset({"common"}),
    "bronze": frozenset({"common", "contracts", "ops", "spark"}),
    "silver": frozenset({"common", "contracts", "ops", "spark"}),
    "reconciliation": frozenset({"common", "contracts", "ops", "spark"}),
    "export": frozenset({"common", "contracts", "ops", "spark"}),
    "storage": frozenset({"common"}),
}


def internal_imports(module_path: Path) -> set[str]:
    syntax_tree = ast.parse(module_path.read_text(encoding="utf-8"))
    imported_modules: set[str] = set()
    for node in ast.walk(syntax_tree):
        if isinstance(node, ast.ImportFrom) and node.module:
            imported_modules.add(node.module)
        elif isinstance(node, ast.Import):
            imported_modules.update(alias.name for alias in node.names)
    return {
        module.split(".")[1]
        for module in imported_modules
        if module.startswith("finflow.") and len(module.split(".")) > 1
    }


def existing_packages() -> list[str]:
    return sorted(path.name for path in PACKAGE_ROOT.iterdir() if (path / "__init__.py").exists())


def test_every_package_has_a_declared_layer() -> None:
    undeclared_packages = set(existing_packages()) - ALLOWED_DEPENDENCIES.keys()

    assert not undeclared_packages, f"declare no SDD §4.2 e aqui: {sorted(undeclared_packages)}"


@pytest.mark.parametrize("package_name", existing_packages())
def test_package_only_imports_allowed_layers(package_name: str) -> None:
    allowed_packages = ALLOWED_DEPENDENCIES[package_name] | {package_name}
    violations = {
        str(module_path.relative_to(PACKAGE_ROOT)): sorted(forbidden)
        for module_path in (PACKAGE_ROOT / package_name).rglob("*.py")
        if (forbidden := internal_imports(module_path) - allowed_packages)
    }

    assert not violations, f"importações fora das camadas permitidas: {violations}"


def test_contracts_do_not_perform_io() -> None:
    io_modules = {"httpx", "sqlite3", "zipfile", "pyspark"}
    offending_files = {
        module_path.name: sorted(io_modules & _top_level_imports(module_path))
        for module_path in (PACKAGE_ROOT / "contracts").rglob("*.py")
        if io_modules & _top_level_imports(module_path)
    }

    assert not offending_files, f"contracts não faz I/O (SDD §4.2): {offending_files}"


def _top_level_imports(module_path: Path) -> set[str]:
    syntax_tree = ast.parse(module_path.read_text(encoding="utf-8"))
    top_level_names: set[str] = set()
    for node in ast.walk(syntax_tree):
        if isinstance(node, ast.ImportFrom) and node.module:
            top_level_names.add(node.module.split(".")[0])
        elif isinstance(node, ast.Import):
            top_level_names.update(alias.name.split(".")[0] for alias in node.names)
    return top_level_names
