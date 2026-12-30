import re
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

DOAP = "{http://usefulinc.com/ns/doap#}"
XMPP = "{https://linkmauve.fr/ns/xmpp-doap#}"
RESOURCE = "{http://www.w3.org/1999/02/22-rdf-syntax-ns#}resource"
ROW = re.compile(r"^\| \[XEP-(\d{4}): [^\]]*?, (\d+(?:\.\d+)+)", re.M)
UNRELEASED = "Not in a release yet."
NOTE_LIMIT = 500
ROW_LIMIT = 200
TEXT_LIMIT = 300
LINK = re.compile(r"\[([^\]]*)\](?:\([^)]*\)|\[[^\]]*\])")
LINK_DEFINITION = re.compile(r"\[[^\]]+\]: ")


def text(element, name):
    child = element.find(XMPP + name)
    return "" if child is None or child.text is None else child.text.strip()


def check_lengths(standards):
    for number, line in enumerate(standards.read_text().splitlines(), 1):
        if LINK_DEFINITION.match(line):
            continue
        kind, limit = ("table row", ROW_LIMIT) if line.startswith("|") else ("line", TEXT_LIMIT)
        length = len(LINK.sub(r"\1", line))
        if length > limit:
            yield f"{standards}:{number}: the {kind} has {length} characters without link targets, more than {limit}"


def check(standards, doap):
    yield from check_lengths(standards)
    documented = dict(ROW.findall(standards.read_text()))
    project = ET.parse(doap).getroot()
    releases = {revision.text.strip() for revision in project.iter(DOAP + "revision")}
    summarized = {}
    for xep in project.iter(XMPP + "SupportedXep"):
        number = re.search(r"xep-(\d{4})", xep.find(XMPP + "xep").get(RESOURCE))[1]
        summarized[number] = xep

    for number in sorted(documented.keys() - summarized.keys()):
        yield f"XEP-{number}: listed in {standards} but not in {doap}"
    for number in sorted(summarized.keys() - documented.keys()):
        yield f"XEP-{number}: listed in {doap} but not in {standards}"
    for number in sorted(documented.keys() & summarized.keys()):
        xep = summarized[number]
        version, since, note = text(xep, "version"), text(xep, "since"), text(xep, "note")
        if version != documented[number]:
            yield f"XEP-{number}: version {version} in {doap} differs from {documented[number]} in {standards}"
        if not since and not note.endswith(UNRELEASED):
            yield f"XEP-{number}: without since, the note in {doap} must end with '{UNRELEASED}'"
        if since and note.endswith(UNRELEASED):
            yield f"XEP-{number}: since {since} contradicts '{UNRELEASED}' in {doap}"
        if since and since not in releases:
            yield f"XEP-{number}: since {since} is not a release in {doap}"
        length = len(" ".join(note.split()))
        if length > NOTE_LIMIT:
            yield f"XEP-{number}: the note in {doap} has {length} characters, more than {NOTE_LIMIT}"


if __name__ == "__main__":
    violations = list(check(Path("docs/STANDARDS.md"), Path("lonewolf.doap")))
    for message in violations:
        print(message, file=sys.stderr)
    sys.exit(bool(violations))
