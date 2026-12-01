import argparse
import json
from pathlib import Path

from pydantic import TypeAdapter

from .contracts import ErrorOutput, TOOLS

PATH = Path(__file__).resolve().parent.parent / "contracts" / "mcp-tools.json"


def spec(model):
    schema = TypeAdapter(model).json_schema()
    schema.setdefault("type", "object")
    return schema


def render():
    return json.dumps({
        "toolErrorSchema": spec(ErrorOutput),
        "tools": [{"name": name, "description": description, "inputSchema": spec(inputs), "outputSchema": spec(outputs)}
                  for name, (inputs, outputs, description) in TOOLS.items()]
    }, ensure_ascii=False, indent=2) + "\n"


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    if parser.parse_args().check:
        if PATH.read_text(encoding="utf-8") != render():
            raise SystemExit("MCP contract differs from the current Pydantic models")
    else:
        PATH.parent.mkdir(exist_ok=True)
        PATH.write_text(render(), encoding="utf-8")
