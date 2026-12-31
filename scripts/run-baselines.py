import argparse
import hashlib
import json
import os
import re
import shutil
import signal
import statistics
import subprocess
import sys
import tomllib
from pathlib import Path

from benchmark_charts import chart

ROOT = Path(__file__).resolve().parents[1]


def chat(rate):
    return {"kind": "messages", "pairs": 1000, "rate_per_second": rate, "body_bytes": 256}


def room(occupants, rooms=1, copies=10_000):
    return {"kind": "rooms", "rooms": rooms, "occupants_per_room": occupants,
            "rate_per_second": copies // occupants, "body_bytes": 256, "persistent": False}


def eventing(rate, accounts=20, item_bytes=256):
    return {"kind": "pep", "groups": 10, "accounts_per_group": accounts, "rate_per_second": rate, "item_bytes": item_bytes}


def logins(rate):
    return {"kind": "churn", "accounts": 1000, "rate_per_second": rate}


def latencies(quantile):
    return [f"latencies.{name}.{quantile}_us" for name in ("login_connect_to_bound", "message_write_start_to_receive")]


CHAT_RATES = [1_000, 3_000, 10_000, 20_000, 30_000, 40_000, 60_000, 80_000, 100_000, 120_000, 140_000, 160_000]
# Each curve has the worker threads of the server and its loads, which grow until one is not delivered in full.
CURVES = {
    "chat-1": (1, {rate: chat(rate) for rate in CHAT_RATES}),
    "chat-2": (2, {rate: chat(rate) for rate in CHAT_RATES}),
    "chat-4": (4, {rate: chat(rate) for rate in CHAT_RATES}),
    "room": (2, {occupants: room(occupants) for occupants in (10, 20, 50, 100, 200, 500, 1_000)}),
    "pep": (2, {rate: eventing(rate) for rate in (50, 100, 200, 400, 600, 800, 1_000, 1_200)}),
    "logins": (1, {rate: logins(rate) for rate in (1_000, 1_500, 2_000, 2_500, 3_000, 3_500)}),
    "rooms": (2, {50: room(50, rooms=20, copies=25_000)}),
    "avatars": (2, {100: eventing(100, accounts=10, item_bytes=100_000)}),
    "idle": (2, {10_000: {"kind": "idle", "connections": 10_000}}),
}
# Each row of the table has its load in words, its curve and its load. None is the highest load delivered in full.
ROWS = {
    "Chat": ("20,000 messages/s, 1,000 pairs", "chat-2", 20_000),
    "One room": ("10,000 copies/s, 200 occupants", "room", 200),
    "Many rooms": ("25,000 copies/s, 20 rooms of 50 occupants", "rooms", 50),
    "Personal eventing": ("400 publishes/s, 8,000 notifications/s", "pep", 400),
    "Avatars": ("100 publishes/s of 100,000 bytes, 1,000 notifications/s", "avatars", 100),
    "Logins": ("1,000 logins/s, one worker thread", "logins", 1_000),
    "Highest login rate": ("{:,} logins/s, one worker thread", "logins", None),
    "Idle connections": ("10,000 connections", "idle", 10_000),
}
# Each chart has its title, its subtitle, the unit of its loads, the ticks of that axis and the names of its curves.
CHARTS = {
    "chat": ("Chat", "Time from sending a message until it arrives, for a server with 1, 2 and 4 worker threads",
             "messages per second", [1_000, 3_000, 10_000, 30_000, 100_000],
             {"chat-1": "1 thread", "chat-2": "2", "chat-4": "4"}),
    "room": ("One room", "Time from sending a message until the last occupant has it, always with 10,000 copies per second",
             "occupants", [10, 20, 50, 100, 200, 500, 1_000], {"room": ""}),
    "pep": ("Personal eventing", "Time from publishing an item until the last of 20 accounts has its notification",
            "publishes per second", [50, 100, 200, 400, 800], {"pep": ""}),
}
# Each metric has its places in result.json, a divisor, the number of decimals and a unit.
METRICS = {
    "p50 (ms)": (latencies("p50"), 1000, 2, ""),
    "p99 (ms)": (latencies("p99"), 1000, 2, ""),
    "Server CPU (cores)": (["telemetry.server.cpu_average_cores.value"], 1, 2, ""),
    "Generator CPU (cores)": (["telemetry.generator.cpu_average_cores.value"], 1, 2, ""),
    "Peak memory": (["telemetry.server.rss_peak_bytes.value"], 1024 * 1024, 1, " MiB"),
    "Memory": (["telemetry.server.incremental_rss_per_connection_bytes.value"], 1024, 1, " KiB for each connection"),
}
CONFIG = """# {programs}
[target]
mode = "local"
server_binary = {server}
server_workers = {workers}
extensions = {extensions}

[scenario]
{scenario}

[measurement]
warmup_ms = 5000
duration_ms = 20000
operation_timeout_ms = 2000
ramp_rate_per_second = 500
connect_concurrency = 64
driver_workers = 4
max_in_flight = 65536
"""


def values(metric, runs):
    paths, divisor, *_ = METRICS[metric]
    found = []
    for result in runs:
        for path in paths:
            value = result
            for key in path.split("."):
                value = (value or {}).get(key)
            if value is not None:
                found.append(value / divisor)
    return found


def cell(metric, runs):
    _, _, decimals, unit = METRICS[metric]
    if not (found := values(metric, runs)):
        return "-"
    middle, low, high = (f"{value:,.{decimals}f}" for value in (statistics.median(found), min(found), max(found)))
    return f"{middle} ({low} to {high}){unit}"


def table(header, rows):
    rule = ["---", *["---:"] * (len(header) - 1)]
    return "\n".join(f"| {' | '.join(row)} |" for row in [header, rule, *rows]) + "\n"


def read(directory):
    try:
        result = json.loads((directory / "result.json").read_text())
    except (OSError, ValueError):
        return None
    return result if result["status"] in ("passed", "degraded") else None


def run(args, server, lacks, name, number, workers, scenario):
    """Measures a load, and once more when it does not pass. A run that an earlier command finished is not repeated."""
    extensions = args.extensions + ["muc"] * (scenario["kind"] == "rooms")
    text = CONFIG.format(
        programs=" ".join(hashlib.sha256(program.read_bytes()).hexdigest() for program in (args.bench, server)),
        server=json.dumps(str(server.resolve())), workers=workers,
        extensions=json.dumps([extension for extension in extensions if extension not in lacks]),
        scenario="\n".join(f"{key} = {json.dumps(value)}" for key, value in scenario.items()))
    config = args.output / f"{name}.toml"
    if config.exists() and config.read_text() != text:
        sys.exit(f"{config} is from another program or load. Use a new directory.")
    config.write_text(text)
    for attempt in (f"{name}-{number}", f"{name}-{number}-repeated"):
        output = args.output / attempt
        if not read(output):
            shutil.rmtree(output, ignore_errors=True)
            print(attempt, end=": ", file=sys.stderr, flush=True)
            tool = subprocess.run([args.bench, "run", "--config", config, "--output", output],
                                  env={**os.environ, "TMPDIR": str(args.output)}, stdout=sys.stderr)
            if tool.returncode == 130:
                sys.exit("Repeat the command to continue.")
        result = read(output)
        if result and result["status"] == "passed":
            break
    return result or sys.exit(f"{attempt} failed. Repeat the command to try again.")


def measure(args):
    runs = {}
    for number in range(1, args.rounds + 1):
        for curve, (workers, loads) in CURVES.items():
            for load, scenario in loads.items():
                result = run(args, args.server, [], f"{curve}-{load}", number, workers, scenario)
                runs.setdefault((curve, load), []).append(result)
                if result["status"] != "passed":
                    break
    full, ends = {}, {}
    for curve, (_, loads) in CURVES.items():
        ends[curve] = next((load for load in loads
                            if any(result["status"] != "passed" for result in runs[curve, load])), None)
        full[curve] = [load for load in loads if not ends[curve] or load < ends[curve]]

    metrics = ["p50 (ms)", "p99 (ms)", "Server CPU (cores)"]
    rows = []
    for name, (words, curve, load) in ROWS.items():
        load = load or max(full[curve], default=0)
        memory = "Memory" if curve == "idle" else "Peak memory"
        cells = [cell(metric, runs[curve, load]) if load in full[curve] else "not in full" for metric in [*metrics, memory]]
        rows.append([f"{name}: {words.format(load)}", *cells])
    print(table(["Load", *metrics, "Server memory"], rows))

    args.images.mkdir(exist_ok=True)
    for image, (title, subtitle, unit, ticks, curves) in CHARTS.items():
        lines, rows = [], []
        for curve, name in curves.items():
            points = [(load, *(statistics.median(values(metric, runs[curve, load])) for metric in metrics[:2]))
                      for load in full[curve]]
            lines.append((name, points, ends[curve]))
            for load in full[curve] + [ends[curve]] * bool(ends[curve]):
                results = runs[curve, load]
                counters = [result["counters"] for result in results]
                delivered = min(count["received_on_time"] / count["planned"] for count in counters)
                skipped = max(sum(count[key] for key in count if key.startswith("skipped_")) / count["planned"]
                              for count in counters)
                times = [cell(metric, results) if load in full[curve] else "-" for metric in metrics[:2]]
                rows.append([f"{load:,}", str(CURVES[curve][0]), f"{delivered:.1%}", f"{skipped:.1%}", *times,
                             cell("Server CPU (cores)", results), cell("Generator CPU (cores)", results)])
        header = [unit.capitalize(), "Worker threads", "Delivered", "Skipped", *metrics, "Generator CPU (cores)"]
        print(f"### {title}\n\n{table(header, rows)}")
        file = args.images / f"{image}.svg"
        if all(points for _, points, _ in lines):
            file.write_text(chart(title, subtitle, unit, ticks, lines))
        else:
            # An older chart would not match the new table.
            file.unlink(missing_ok=True)
            print(f"There is no {file.name}, because a curve has no load that was delivered in full.\n")


def compare(args):
    sides = {"baseline": (args.baseline, args.baseline_lacks), "candidate": (args.candidate, [])}
    cases = {}
    for name, (_, curve, load) in ROWS.items():
        if load:
            workers, loads = CURVES[curve]
            cases[name] = f"{curve}-{load}", workers, loads[load], {
                side: [] for side, (_, lacks) in sides.items() if loads[load]["kind"] not in lacks}
    for number in range(1, args.rounds + 1):
        for label, workers, scenario, runs in cases.values():
            for side in runs if number % 2 else reversed(runs):
                runs[side].append(run(args, *sides[side], f"{label}-{side}", number, workers, scenario))

    for name, (*_, runs) in cases.items():
        builds = [results[0]["target"]["server_build"] for results in runs.values()]
        header = ["", *(f"{build['version']} ({build['commit']})" for build in builds), *["Change"][:len(runs) - 1]]
        rows = []
        for metric in METRICS:
            found = [values(metric, results) for results in runs.values()]
            if not all(found):
                continue
            rows.append([metric, *(cell(metric, results) for results in runs.values())])
            if len(found) == 2:
                before, after = map(statistics.median, found)
                spread = max(max(side) - min(side) for side in found)
                # A single run does not show its spread, so it cannot show a clear difference.
                clear = args.rounds > 1 and spread < abs(after - before)
                rows[-1].append(f"{(after - before) / before:+.1%}" if before and clear else "-")
        print(f"### {name}: {ROWS[name][0]}\n\n{table(header, rows)}")
        for side, results in runs.items():
            for number, result in enumerate(results, 1):
                if result["status"] != "passed":
                    print(f"Round {number} of the {side} was not delivered in full.\n")


def main():
    shared = argparse.ArgumentParser(add_help=False)
    shared.add_argument("--bench", type=Path, required=True, help="lonewolfbench executable")
    shared.add_argument("--output", type=Path, required=True,
                        help="directory for the results and the databases, on the disk to measure")
    parser = argparse.ArgumentParser(description="Measure one server for docs/BENCHMARKS.md, or compare two servers.",
                                     epilog="Repeat a command with the same directory to continue after an interruption.")
    commands = parser.add_subparsers(required=True)

    command = commands.add_parser("measure", parents=[shared], help="print the tables and write the charts for one server")
    command.add_argument("--server", type=Path, required=True, help="server executable")
    command.add_argument("--rounds", type=int, default=3)
    command.add_argument("--images", type=Path, default=ROOT / "docs/benchmarks", help="directory for the charts")
    command.set_defaults(command=measure)

    command = commands.add_parser("compare", parents=[shared], help="run the loads of the table on two servers in turns")
    command.add_argument("--baseline", type=Path, required=True, help="server executable of the older version")
    command.add_argument("--candidate", type=Path, required=True, help="server executable of the newer version")
    command.add_argument("--baseline-lacks", action="append", default=[], metavar="EXTENSION",
                         help="extension that is on by default and that the older version does not have")
    command.add_argument("--rounds", type=int, default=5)
    command.set_defaults(command=compare)

    args = parser.parse_args()
    args.output = args.output.resolve()
    args.output.mkdir(exist_ok=True)
    reference = (ROOT / "examples/lonewolf.toml").read_text()
    args.extensions = tomllib.loads(re.search(r"^# (extensions = .*)", reference, re.MULTILINE)[1])["extensions"]
    # The tool must get time to stop its server after Ctrl-C, so only its exit code ends the rounds.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    args.command(args)


if __name__ == "__main__":
    main()
