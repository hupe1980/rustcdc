"""Flag removed and retyped editor fields across releases. Run from the repo root."""
import json
from pathlib import Path
import re
import subprocess
import sys

SCHEMA = Path("crates/rustcdc-server/schema/config.json")


def git(*args):
    return subprocess.check_output(["git", *args], text=True).strip()


def fields(schema):
    result = {}

    def visit(node, path):
        if not isinstance(node, dict):
            return
        for key, child in node.get("properties", {}).items():
            field = f"{path}.{key}"
            visit(child, field)
            result.setdefault(field, set())
        for keyword in ("type", "$ref", "format", "const", "enum"):
            if keyword in node:
                values = node[keyword]
                for value in values if isinstance(values, list) else [values]:
                    result.setdefault(path, set()).add((keyword, str(value)))
        visit(node.get("items"), path + "[]")
        visit(node.get("additionalProperties"), path + ".*")
        for group in ("oneOf", "allOf", "anyOf"):
            for branch in node.get(group, []):
                # Discriminators survive variant reordering and distinguish shared keys.
                tags = [f"{k}={v['const']}" for k, v in branch.get("properties", {}).items()
                        if "const" in v]
                suffix = "[" + ",".join(sorted(tags)) + "]" if tags else ""
                visit(branch, path + suffix)

    visit(schema, "config")
    for name, node in schema.get("definitions", {}).items():
        visit(node, name)
    return result


def unreported(before, after, notes):
    current = fields(after)
    return sorted(key for key, types in fields(before).items()
                  if (key not in current or types - current[key])
                  and f"`{key}`" not in notes)


def main():
    current = json.loads(SCHEMA.read_text())
    if git("rev-parse", "--is-shallow-repository") != "false":
        sys.exit("Fetch full history and tags to compare configuration schemas")
    for tag in git("tag", "--merged", "HEAD", "--sort=-v:refname", "--list", "v[0-9]*").splitlines():
        if not re.fullmatch(r"v\d+\.\d+\.\d+", tag):
            continue
        if not git("ls-tree", "--name-only", tag, "--", str(SCHEMA)):
            continue
        previous = json.loads(git("show", f"{tag}:{SCHEMA}"))
        notes = re.split(r"^## ", Path("CHANGELOG.md").read_text(), flags=re.M)[1]
        missing = unreported(previous, current, notes)
        if missing:
            sys.exit(f"Document config breaks since {tag} in the newest CHANGELOG section:\n"
                     + "\n".join(f"`{key}`" for key in missing))
        print(f"Checked config fields against {tag}")
        return
    print("First editor schema. No earlier release contains a baseline.")


if __name__ == "__main__":
    main()
