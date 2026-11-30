#!/usr/bin/env python3
"""Breaks the seal on purpose and checks that check.sh sees it, so a pass means something.

Each change lands on a throwaway copy of the tree, and nothing touches this one. Run it from
the repository root:

    python3 .claude/skills/verify-drain/prove.py code     the changes to the Go code
    python3 .claude/skills/verify-drain/prove.py model    the changes to model/Drain.tla
"""
import pathlib, shutil, subprocess, sys, tempfile

SHARD, NODE, WRITES, SPEC = "internal/store/shard.go", "internal/protocol/node.go", "internal/protocol/writes.go", "model/Drain.tla"
CHANGES = {
    "code": [
        ("a sealed shard takes inbound data", SHARD,
         "if sh.sealed.Load() || !admit() {\n\t\treturn nil, ErrSealed",
         "if !admit() {\n\t\treturn nil, ErrSealed"),
        ("a sealed shard still acknowledges a matching digest", SHARD,
         "if sh.sealed.Load() || !admit() {\n\t\treturn Comparison{}, ErrSealed",
         "if !admit() {\n\t\treturn Comparison{}, ErrSealed"),
        ("a release takes custody and leaves the shard unsealed", NODE,
         "\tt.Store.Shard(id.Part).Seal()\n\tn.endSessions(id)\n\tn.custody[id] = newCustody(id, t.R)",
         "\tn.endSessions(id)\n\tn.custody[id] = newCustody(id, t.R)"),
        ("a seal leaves earlier exchanges running", NODE,
         "\tt.Store.Shard(id.Part).Seal()\n\tn.endSessions(id)\n\tn.custody[id] = newCustody(id, t.R)",
         "\tt.Store.Shard(id.Part).Seal()\n\tn.custody[id] = newCustody(id, t.R)"),
        ("a drain seals nothing", NODE,
         "if !n.broken.WriteDuringDrain {\n\t\t\t\tsh.Seal()\n\t\t\t}",
         "if false {\n\t\t\t\tsh.Seal()\n\t\t\t}"),
        ("a delete stamps as a write and can lose its own millisecond", WRITES,
         "\t\tstamp = n.cfg.Clock.NextDelete\n",
         ""),
    ],
    "model": [
        ("the spec lets a sealed node take writes", SPEC,
         "/\\ ~Sealed(n, p) \\/ SealedHolderWrites",
         "/\\ TRUE"),
        ("the spec lets a sealed node acknowledge", SPEC,
         "/\\ ~Sealed(dst, p) \\/ SealedHolderAcks",
         "/\\ TRUE"),
    ],
}

root = pathlib.Path(__file__).resolve().parents[3]
stage = sys.argv[1] if len(sys.argv) > 1 else ""
if stage not in CHANGES:
    sys.exit(__doc__)

escaped = 0
for name, path, old, new in CHANGES[stage]:
    with tempfile.TemporaryDirectory() as tmp:
        copy = pathlib.Path(tmp) / "tree"
        shutil.copytree(root, copy, ignore=shutil.ignore_patterns(".git", ".audit"))
        target = copy / path
        text = target.read_text()
        if text.count(old) != 1:
            sys.exit(f"{name}: {path} no longer holds the line this change replaces, so update prove.py")
        target.write_text(text.replace(old, new))
        run = subprocess.run(["bash", ".claude/skills/verify-drain/check.sh", stage], cwd=copy,
                             stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        print(f"== {name} ({path})")
        print("\n".join(line for line in run.stdout.splitlines() if not line.startswith("[info]")))
        caught = run.returncode != 0
        print(f"== {'CAUGHT' if caught else 'ESCAPED'}: {name}\n", flush=True)
        escaped += not caught

print(f"{len(CHANGES[stage]) - escaped} of {len(CHANGES[stage])} changes caught")
sys.exit(1 if escaped else 0)
