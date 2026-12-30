import ast
from pathlib import Path
import types


SOURCE = Path(__file__).resolve().parents[1] / "taostest" / "components" / "adapter.py"


def test_adapter_ready_checks_ping_endpoint():
    """Verify startup readiness checks the adapter's REST ping endpoint."""
    tree = ast.parse(SOURCE.read_text(encoding="utf-8"))
    adapter_class = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "TaosAdapter")
    method = next(node for node in adapter_class.body if isinstance(node, ast.FunctionDef) and node.name == "_adapter_ready")
    calls = []

    class Response:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

    def urlopen(url, timeout):
        calls.append((url, timeout))
        return Response()

    namespace = {
        "urllib": types.SimpleNamespace(request=types.SimpleNamespace(urlopen=urlopen)),
        "time": types.SimpleNamespace(sleep=lambda _seconds: None),
    }
    exec(compile(ast.Module(body=[method], type_ignores=[]), str(SOURCE), "exec"), namespace)
    assert namespace["_adapter_ready"](None, {"spec": {"adapter_config": {"port": 6041}}})
    assert calls == [("http://127.0.0.1:6041/-/ping", 2)]
