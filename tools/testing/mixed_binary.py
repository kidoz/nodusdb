#!/usr/bin/env python3
"""Run the process compatibility gate with pinned readers or an explicit candidate."""
import argparse
import hashlib
import json
import os
import signal
import shutil
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[2]
OLD = "65313a236ce54adb510dde1835e4a652ece3a0e8"
OLD_BASE = "31897cd7d7bbbf7b51cc3d522a2a77f4e7ec908a"
OLD_TREE = "879a5fd893f41dd59d735cb086ba4600076e92ef"
OLD_PATCH = ROOT / "tools/testing/fixtures/r6a-maintenance.patch"
OLD_PATCH_SHA = "33f63b8799a704a93b914987bbb22428fd004726d69bb54805bb12727880b38b"
NEW = "d1989d3c0d21d22f60507b681d1eb288a8f42dce"
DDL_BASELINE = "64cdf06a4448ccefa6102b1e5603815305c7304d"
TXN_BASELINE = "1f458b41ee130f2c7a8df85cd4ab8ac9119d3d2e"


def run(args, **kwargs):
    deadline = kwargs.pop("timeout", None)
    # Own the process group so a timeout/interrupt also terminates server
    # grandchildren even if Cargo or the Rust test cannot run Drop handlers.
    with subprocess.Popen(args, cwd=ROOT, start_new_session=True, **kwargs) as child:
        try:
            code = child.wait(timeout=deadline)
        except BaseException:
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            child.wait()
            raise
        if code:
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            raise subprocess.CalledProcessError(code, args)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def patched_tree(base, patch, patch_sha, expected_tree, repo=ROOT):
    """Reconstruct the reviewed maintenance tree without touching the user's index.

    The backport commit may be absent in a fresh main-branch checkout. Its source
    is still reproducible from the reachable base, checked-in patch and tree pin.
    No capability or production configuration is rewritten by the build.
    """
    require(sha(patch) == patch_sha, "maintenance patch hash changed")
    with tempfile.TemporaryDirectory(prefix="nodus-backport-index-") as temporary:
        env = dict(os.environ, GIT_INDEX_FILE=str(Path(temporary) / "index"))
        def git(*args):
            return subprocess.check_output(["git", *args], cwd=repo, env=env)
        git("read-tree", base)
        git("apply", "--cached", "--binary", str(patch.resolve()))
        tree = git("write-tree").decode().strip()
    require(tree == expected_tree, "maintenance source tree changed")
    return tree


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--build-only", action="store_true")
    parser.add_argument("--reuse-builds", action="store_true")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--candidate", action="store_true",
                      help="historical diagnostic matrix including unsupported executable downgrades")
    mode.add_argument("--forward", action="store_true",
                      help="qualify the working tree through level 8 with the pinned level-5 reader")
    parser.add_argument("--diagnose", action="store_true",
                        help="continue after known snapshot-login failures using explicit restarts; gate still fails")
    args = parser.parse_args()
    out = (args.output or Path(tempfile.mkdtemp(prefix="nodus-mixed-"))).resolve()
    out.mkdir(parents=True, exist_ok=True)
    env = os.environ.copy()
    # Separate targets are essential: Cargo can reuse path-package fingerprints
    # across relocated archives with preserved historical mtimes.
    env["CARGO_TARGET_DIR"] = str(ROOT / "target/mixed-binary-build/harness")
    env["CARGO_PROFILE_DEV_DEBUG"] = "0"
    env["CARGO_PROFILE_TEST_DEBUG"] = "0"
    old_tree = patched_tree(OLD_BASE, OLD_PATCH, OLD_PATCH_SHA, OLD_TREE)
    manifest = {"schema_version": 2, "old_revision": OLD, "new_revision": NEW,
                "old_base_revision": OLD_BASE, "old_tree": old_tree,
                "old_patch_sha256": OLD_PATCH_SHA,
                "rustc": subprocess.check_output(["rustc", "--version"], text=True).strip(),
                "binaries": {}}
    for label, revision in [("old", OLD), ("new", NEW)]:
        binary = out / ("nodusd-" + label)
        if not args.reuse_builds:
            source = out / ("source-" + label)
            source.mkdir(exist_ok=False)
            archive = out / (label + ".tar")
            source_ref = old_tree if label == "old" else revision
            run(["git", "archive", "--format=tar", "--output", str(archive), source_ref])
            run(["tar", "-xf", str(archive), "-C", str(source)])
            build_env = dict(env, CARGO_TARGET_DIR=str(ROOT / "target/mixed-binary-build" / revision))
            with (out / ("build-" + label + ".log")).open("w") as log:
                run(["cargo", "build", "--locked", "-p", "nodus_server", "--bin",
                     "nodus_server", "--manifest-path", str(source / "Cargo.toml")],
                    env=build_env, stdout=log, stderr=subprocess.STDOUT)
            shutil.copy2(Path(build_env["CARGO_TARGET_DIR"]) / "debug/nodus_server", binary)
        require(binary.is_file(), f"missing {binary}")
        manifest["binaries"][label] = {"path": str(binary), "sha256": sha(binary),
                                     "lock_sha256": sha(out / ("source-" + label) / "Cargo.lock")}
    require(manifest["binaries"]["old"]["sha256"] != manifest["binaries"]["new"]["sha256"], "identical binaries")
    manifest_path = out / "builds.json"
    if args.reuse_builds:
        require(json.loads(manifest_path.read_text()) == manifest, "build identity changed")
    else:
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    print(f"Pinned binaries and evidence: {out}", flush=True)
    new_binary = out / "nodusd-new"
    pinned_dir = out
    if args.candidate or args.forward:
        for level, pinned, identity_file in [(4, TXN_BASELINE, "transaction-baseline.json"),
                                              (5, DDL_BASELINE, "ddl-baseline.json")]:
            baseline = out / f"nodusd-level{level}"
            source = out / f"source-level{level}"
            identity_path = out / identity_file
            if not baseline.is_file():
                source.mkdir(exist_ok=False)
                archive = out / f"level{level}.tar"
                run(["git", "archive", "--format=tar", "--output", str(archive), pinned])
                run(["tar", "-xf", str(archive), "-C", str(source)])
                build_env = dict(env, CARGO_TARGET_DIR=str(ROOT / "target/mixed-binary-build" / pinned))
                with (out / f"build-level{level}.log").open("w") as log:
                    run(["cargo", "build", "--locked", "-p", "nodus_server", "--bin", "nodus_server",
                         "--manifest-path", str(source / "Cargo.toml")],
                        env=build_env, stdout=log, stderr=subprocess.STDOUT)
                shutil.copy2(Path(build_env["CARGO_TARGET_DIR"]) / "debug/nodus_server", baseline)
                identity_path.write_text(json.dumps({
                    "revision": pinned, "binary_sha256": sha(baseline),
                    "lock_sha256": sha(source / "Cargo.lock"), "rustc": manifest["rustc"],
                }, indent=2) + "\n")
            require(json.loads(identity_path.read_text()) == {
                "revision": pinned, "binary_sha256": sha(baseline),
                "lock_sha256": sha(source / "Cargo.lock"), "rustc": manifest["rustc"],
            }, f"level-{level} baseline identity changed")
        if args.forward:
            # Keep each run's result separate from the historical matrix.
            out = Path(tempfile.mkdtemp(prefix="forward-", dir=pinned_dir))
            print(f"Forward evidence: {out}", flush=True)
            env["CARGO_TARGET_DIR"] = str(Path(os.environ.get(
                "CARGO_TARGET_DIR", ROOT / "target/mixed-binary-build/forward")).resolve())
        # Keep historical artifacts intact. A candidate is explicitly identified
        # by HEAD, the tracked patch, untracked crate sources and binary hash.
        patch = subprocess.check_output(["git", "diff", "--binary", "HEAD", "--", "Cargo.toml", "Cargo.lock", "crates"], cwd=ROOT)
        (out / "candidate.patch").write_bytes(patch)
        untracked = subprocess.check_output(["git", "ls-files", "--others", "--exclude-standard", "-z", "crates"], cwd=ROOT).decode().split("\0")
        sources = {}
        for name in filter(None, untracked):
            destination = out / "candidate-untracked" / name
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(ROOT / name, destination)
            sources[name] = sha(destination)
        identity = {"base_revision": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
                    "patch_sha256": sha(out / "candidate.patch"), "untracked_sources": sources}
        fingerprint = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
        build_env = dict(env, CARGO_TARGET_DIR=str(ROOT / "target/mixed-binary-build" / ("candidate-" + fingerprint)))
        profile = "release" if args.forward else "debug"
        if args.forward:
            build_env = env
            identity.update(profile=profile, guard_sha256=sha(ROOT / "deploy/nodus-check-reader"))
        with (out / "build-candidate.log").open("w") as log:
            run(["cargo", "build", "--locked", "-p", "nodus_server", "--bin", "nodus_server",
                 *(["--release"] if args.forward else [])],
                env=build_env, stdout=log, stderr=subprocess.STDOUT)
        new_binary = out / "nodusd-candidate"
        shutil.copy2(Path(build_env["CARGO_TARGET_DIR"]) / profile / "nodus_server", new_binary)
        identity.update(binary_sha256=sha(new_binary), lock_sha256=sha(ROOT / "Cargo.lock"), rustc=manifest["rustc"])
        (out / "candidate.json").write_text(json.dumps(identity, indent=2) + "\n")
    if args.build_only:
        return
    env.update(NODUS_MIXED_OLD=str(pinned_dir / "nodusd-old"),
               NODUS_MIXED_NEW=str(new_binary), NODUS_MIXED_OUTPUT=str(out))
    env["NODUS_MIXED_DIAGNOSE"] = "1" if args.diagnose else "0"
    env.pop("NODUS_MIXED_TXN_AUTHORITY", None)
    env.pop("NODUS_MIXED_V4", None)
    env.pop("NODUS_MIXED_V5", None)
    test = "pinned_binary_upgrade_matrix"
    expected = 27 if args.candidate else 14
    if args.forward:
        test = "transactional_ddl_previous_reader_boundary"
        expected = 8
        env["NODUS_MIXED_V5"] = str(pinned_dir / "nodusd-level5")
    elif args.candidate:
        env["NODUS_MIXED_TXN_AUTHORITY"] = "1"
        env["NODUS_MIXED_V4"] = str(out / "nodusd-level4")
        env["NODUS_MIXED_V5"] = str(out / "nodusd-level5")
    (out / "results.json").unlink(missing_ok=True)
    try:
        with (out / "test.log").open("w") as log:
            run(["cargo", "test", "--locked", "-p", "nodus_distributed_tests", "--test",
                 "mixed_binary", *(["--release"] if args.forward else []),
                 "--", "--ignored", "--exact", test,
                 "--nocapture"], env=env, stdout=log, stderr=subprocess.STDOUT, timeout=1200)
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as error:
        raise SystemExit(f"FAIL: {error}; see {out / 'test.log'} and {out / 'results.json'}") from error
    result = json.loads((out / "results.json").read_text())
    require(result["passed"] is True and result["matrix_completed"] is True
            and len(result["checks"]) == expected
            and not result["blockers"], "incomplete or blocked matrix")
    print(f"PASS: {len(result['checks'])} checkpoints; see {out / 'results.json'}", flush=True)


if __name__ == "__main__":
    main()
