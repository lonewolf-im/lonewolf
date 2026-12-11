import subprocess
import sys
from pathlib import Path

from tree_sitter import Language, Parser, Query, QueryCursor
import tree_sitter_rust

RUST = Language(tree_sitter_rust.language())
ATTRIBUTE = Query(RUST, "(attribute . (identifier) @name)")


def check(source):
    tree = Parser(RUST).parse(source.read_bytes())
    names = QueryCursor(ATTRIBUTE).captures(tree.root_node).get("name", [])
    for node in sorted(names, key=lambda node: node.start_byte):
        if node.text == b"path":
            yield (f"{source}:{node.start_point.row + 1}: #[path] attribute; put the module at its default "
                   "location, such as <module>/tests.rs beside <module>/mod.rs")


if __name__ == "__main__":
    # e2e/ is not checked: its test binaries share support modules, which only #[path] can reach.
    sources = sys.argv[1:] or subprocess.check_output(["git", "ls-files", "crates/*.rs"], text=True).split()
    violations = [message for source in sources for message in check(Path(source))]
    for message in violations:
        print(message, file=sys.stderr)
    sys.exit(bool(violations))
