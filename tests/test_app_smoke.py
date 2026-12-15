"""Basic import and route-contract smoke tests."""
from main import app

def test_app_has_expected_metadata():
    assert app.title == "TENSORA Molecular Research API"
    assert app.version == "3.2.0"

def test_critical_routes_are_registered():
    paths = {route.path for route in app.routes}
    expected = {
        "/", "/health", "/api/quantum/status", "/api/library",
        "/api/predict", "/api/v1/chemistry/ligand",
        "/api/v1/chemistry/render", "/api/v1/chemistry/conformer",
        "/api/v1/chemistry/dmrg", "/api/v1/docking",
        "/api/v1/verify/chsh", "/api/v1/verify/chsh/run",
        "/api/v1/research/chat", "/api/v1/ledger/recent",
        "/api/v1/ledger/merkle", "/api/v1/jobs/export.md",
        "/api/v1/jobs/export.pdf",
    }
    assert expected.issubset(paths)
