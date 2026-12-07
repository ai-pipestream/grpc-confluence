"""Prints the Node major version of the Forge app's runtime.

python3 scripts/forge_node_major.py grpc-confluence-forge/manifest.yml

Reads app.runtime.name from the manifest (for example nodejs22.x gives 22)
and fails unless the manifest has exactly one app.runtime.name of the form
nodejs<major>.x. Uses the Python standard library only.
"""
import re
import sys

RUNTIME = re.compile(r"nodejs(\d+)\.x")


def node_major(text):
    """The major of app.runtime.name; ValueError unless there is exactly one."""
    found = []
    path = []
    for line in text.splitlines():
        stripped = line.split("#", 1)[0].rstrip()
        if not stripped.strip() or stripped.lstrip().startswith("- "):
            continue
        indent = len(stripped) - len(stripped.lstrip())
        key, sep, value = stripped.strip().partition(":")
        if not sep:
            continue
        while path and path[-1][0] >= indent:
            path.pop()
        keys = [name for _, name in path] + [key]
        if keys == ["app", "runtime", "name"]:
            found.append(value.strip().strip("'\""))
        if not value.strip():
            path.append((indent, key))
    if len(found) != 1:
        raise ValueError("expected exactly one app.runtime.name, found %d" % len(found))
    match = RUNTIME.fullmatch(found[0])
    if not match:
        raise ValueError("app.runtime.name %r is not nodejs<major>.x" % found[0])
    return match.group(1)


def main(argv):
    if len(argv) != 2:
        print("usage: forge_node_major.py <manifest.yml>", file=sys.stderr)
        return 2
    with open(argv[1], encoding="utf-8") as manifest:
        text = manifest.read()
    try:
        print(node_major(text))
    except ValueError as error:
        print("%s: %s" % (argv[1], error), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
