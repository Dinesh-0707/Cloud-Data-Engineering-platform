"""Validate every JSON file of the Power BI project against Microsoft's published schemas.

Each PBIR / PBIP file declares its schema in "$schema"
(https://developer.microsoft.com/json-schemas/fabric/...). Schemas and the schemas they
reference are fetched from github.com/microsoft/json-schemas and cached locally.

Usage: python powerbi/validate_pbip.py [project_dir]     (pip install jsonschema)
"""

from __future__ import annotations

import json
import ssl
import sys
import urllib.request
from pathlib import Path

from jsonschema import Draft7Validator, validators
from referencing import Registry, Resource

PREFIX = "https://developer.microsoft.com/json-schemas/"
RAW = "https://raw.githubusercontent.com/microsoft/json-schemas/main/"
CACHE = Path(__file__).parent / ".schema-cache"

try:  # some Python installs (e.g. python.org builds on macOS) ship without CA certificates
    import certifi

    SSL_CONTEXT = ssl.create_default_context(cafile=certifi.where())
except ImportError:
    SSL_CONTEXT = ssl.create_default_context()


def fetch(uri: str) -> dict:
    uri = uri.split("#", 1)[0]
    path = CACHE / uri.removeprefix(PREFIX)
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        with urllib.request.urlopen(RAW + uri.removeprefix(PREFIX), timeout=30,
                                    context=SSL_CONTEXT) as resp:
            path.write_bytes(resp.read())
    return json.loads(path.read_text())


def retrieve(uri: str) -> Resource:
    return Resource.from_contents(fetch(uri))


def main() -> int:
    root = Path(sys.argv[1] if len(sys.argv) > 1 else Path(__file__).parent)
    registry = Registry(retrieve=retrieve)
    checked, errors = 0, []
    for path in sorted(root.rglob("*.json")):
        if ".schema-cache" in path.parts or path.name.startswith("_"):
            continue
        doc = json.loads(path.read_text())
        schema_uri = doc.get("$schema") if isinstance(doc, dict) else None
        if not schema_uri or not schema_uri.startswith(PREFIX):
            continue
        schema = fetch(schema_uri)
        cls = validators.validator_for(schema, default=Draft7Validator)
        validator = cls(schema, registry=registry)
        checked += 1
        for err in sorted(validator.iter_errors(doc), key=lambda e: list(e.path)):
            loc = "/".join(str(p) for p in err.absolute_path) or "(root)"
            errors.append(f"{path.relative_to(root)} :: {loc} :: {err.message[:300]}")
    for e in errors:
        print("ERROR", e)
    print(f"Validated {checked} files against Microsoft schemas: {len(errors)} errors")
    return 1 if errors or checked == 0 else 0


if __name__ == "__main__":
    sys.exit(main())
