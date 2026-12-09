import os
import re
import subprocess
import sys

TYPES = ("feat", "fix", "refactor", "perf", "chore", "docs", "test", "style")
TITLE = re.compile(rf"(?:{'|'.join(TYPES)}): \S")
TOOLS = r"copilot|cursor|chatgpt|openai|gpt|gemini|codex|aider|windsurf|codeium|anthropic"
TOOL_DOMAINS = r"anthropic\.com|openai\.com|cursor\.(?:com|sh)|aider\.chat|codeium\.com|windsurf\.com"
ATTRIBUTION = (
    # Plain "Claude" is also a human name, so a co-author counts only with a model name or vendor address.
    re.compile(
        rf"^co-authored-by:.*(?:\b(?:{TOOLS}|claude (?:code|opus|sonnet|haiku|fable))\b|[@.](?:{TOOL_DOMAINS})>)",
        re.I | re.M,
    ),
    re.compile(rf"\b(?:generated|made|created|written|built)\s+(?:with|by|using)\s+\[?(?:claude|{TOOLS})\b", re.I),
    re.compile(r"\bclaude\.(?:com/claude-code|ai/code)\b|\bcursor\.(?:com|sh)\b", re.I),
)


def commits(base, head):
    # GitHub's update-branch button adds unsigned merge commits, and squash merging discards them.
    log = subprocess.check_output(
        ["git", "log", "--no-merges", "-z",
         "--format=%H%x1f%an <%ae>%x1f%cn <%ce>%x1f%(trailers:key=Signed-off-by,valueonly,separator=%x1e)%x1f%B",
         f"{base}..{head}"],
        text=True,
    )
    for entry in filter(None, log.split("\0")):
        sha, author, committer, signoffs, message = entry.split("\x1f", 4)
        yield sha, author, committer, set(filter(None, signoffs.split("\x1e"))), message


def signed(author, committer, signoffs):
    # Web commits have GitHub as committer, so the author's sign-off is accepted too.
    if {author, committer} & signoffs:
        return True
    # GitHub App bots sign off with a support address that differs from their commit address.
    name = author.partition(" <")[0]
    return name.endswith("[bot]") and any(s.startswith(f"{name} <") for s in signoffs)


def attributed(text):
    return any(pattern.search(text) for pattern in ATTRIBUTION)


def problems(base, head, title, body):
    if not TITLE.match(title):
        yield f"PR title: start with one of {', '.join(TYPES)} followed by ': '"
    for place, text in (("PR title", title), ("PR description", body)):
        if attributed(text):
            yield f"{place}: remove AI or tool attribution"
    for sha, author, committer, signoffs, message in commits(base, head):
        if not signed(author, committer, signoffs):
            yield f"commit {sha[:12]}: add a Signed-off-by trailer that matches its author or committer"
        if attributed(message):
            yield f"commit {sha[:12]}: remove AI or tool attribution"


if __name__ == "__main__":
    found = list(problems(sys.argv[1], sys.argv[2], os.environ.get("PR_TITLE", ""), os.environ.get("PR_BODY", "")))
    for problem in found:
        print(problem, file=sys.stderr)
    sys.exit(bool(found))
