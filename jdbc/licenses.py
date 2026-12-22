#!/usr/bin/env python3
"""Writes the licenses of the Rust libraries inside the engine, which go in the JAR."""
import json, pathlib, subprocess, sys

# Windows would use a code page.
sys.stdout.reconfigure(encoding="utf-8", newline="\n")

platforms = ["x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu", "x86_64-apple-darwin", "aarch64-apple-darwin", "x86_64-pc-windows-msvc"]
command = ["cargo", "metadata", "--format-version", "1", "--locked"]
for p in platforms:
    command += ["--filter-platform", p]
data = json.loads(subprocess.check_output(command))
packages = {p["id"]: p for p in data["packages"]}
nodes = {n["id"]: n for n in data["resolve"]["nodes"]}

# Only what ends up in the program: neither build nor test dependencies.
found, queue = set(), [data["resolve"]["root"]]
while queue:
    node = queue.pop()
    if node in found:
        continue
    found.add(node)
    queue += [d["pkg"] for d in nodes[node]["deps"] if any(k["kind"] is None for k in d["dep_kinds"])]
found.discard(data["resolve"]["root"])

texts = {}
print("Libraries inside the Trevo engine\n")
for p in sorted((packages[i] for i in found), key=lambda p: (p["name"], p["version"])):
    name = f'{p["name"]} {p["version"]}'
    print(f'{name}: {p["license"] or "see its license file"} - {p["repository"] or ""}')
    folder = pathlib.Path(p["manifest_path"]).parent
    for f in sorted(folder.iterdir()):
        if f.is_file() and f.name.upper().startswith(("LICENSE", "LICENCE", "COPYING", "NOTICE", "COPYRIGHT", "UNLICENSE")):
            texts.setdefault(f.read_text(encoding="utf-8", errors="replace").strip(), []).append(name)
for text, names in texts.items():
    print("\n" + "=" * 80 + "\n" + ", ".join(names) + "\n" + "=" * 80 + "\n\n" + text)
if len(found) < 100:
    sys.exit("too few libraries: something is wrong")
