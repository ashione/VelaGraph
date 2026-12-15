"""Opt-in regressions on copies of two trusted, extracted Actions artifacts."""
import argparse
import json
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory


def different_digest(value):
    return value[:-1] + ("1" if value[-1] == "0" else "0")


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("variants", type=Path)
    parser.add_argument("--with-default", required=True, type=Path)
    args, build = parser.parse_known_args()
    with TemporaryDirectory() as tmp:
        variants = shutil.copytree(args.variants, Path(tmp) / "variants")
        default = shutil.copytree(args.with_default, Path(tmp) / "default")
        script = Path(__file__).with_name("verify_optional_overlap.py")

        def check(reason=None, label="valid pair"):
            reply = subprocess.run([sys.executable, script, variants, "--with-default", default, *build],
                                   capture_output=True, text=True, timeout=30)
            if reason is None:
                reply.check_returncode()
                summary = json.loads(reply.stdout)
                if summary["default"]["mode"] != "strict" or not summary["default"]["network_cut"]:
                    raise AssertionError("incomplete default checks")
            elif reply.returncode != 1 or reply.stdout or reason not in reply.stderr:
                raise AssertionError((reason, reply.returncode, reply.stdout, reply.stderr))
            print("PASS", label, reason or "")

        def change(path, reason, **fields):
            original = path.read_bytes()
            if fields:
                path.write_text(json.dumps({**json.loads(original), **fields}))
            else:
                path.unlink()
            check(reason, str(path.relative_to(tmp)))
            path.write_bytes(original)

        check()
        placement, = default.glob("velagraph-fixed-compose-*/result.json")
        overlap, = default.glob("fixed-overlap-*/overlap.json")
        relay, = default.glob("fixed-network-cut-*/network-cut.json")
        traffic, = variants.glob("read-traffic/fixed-overlap-*/overlap.json")
        pages, = variants.glob("retained-page/fixed-overlap-*/overlap.json")
        for path in (placement, overlap, relay, traffic, pages):
            change(path, "exactly one")
        change(relay.parent / "prepare-witness/held.json", "held.json")
        change(pages.parent / "write-witness/released.json", "released.json")
        # Keep valid field shapes while changing a single provenance input.
        for path, key in ((overlap, "attempt"), (relay, "run_id")):
            value = json.loads(path.read_bytes())[key]
            change(path, "Actions run/attempt mismatch", **{key: str(int(value) + 1)})
        for path, key in ((placement, "tree"), (traffic, "revision"),
                          (pages, "gateway_sha256"), (placement, "member_sha256")):
            value = json.loads(path.read_bytes())[key]
            reason = f"mismatched {key}" if key.endswith("sha256") else "checkout provenance mismatch"
            change(path, reason, **{key: different_digest(value)})
        # Keep each individual roster valid while reusing an ID across archives.
        members = json.loads(traffic.read_bytes())["members"]
        members["other"] = json.loads(placement.read_bytes())["containers"]["other"]
        change(traffic, "default and optional runs reused a container", members=members)
        # Change both default images together so the old two-run check still agrees.
        for path, key in ((placement, "image"), (overlap, "image_id")):
            record = json.loads(path.read_bytes())
            record[key] = different_digest(record[key])
            path.write_text(json.dumps(record))
        check("unexpected default runtime image", "both default images")


if __name__ == "__main__":
    main()
