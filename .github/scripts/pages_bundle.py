#!/usr/bin/env python3
"""📦️ Pack and verify a single-host Pages export without rebuilding it."""
import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import tempfile

BLOCK = 1024 * 1024
CHUNK = 64 * 1024 * 1024
GIT_LIMIT = 100 * 1024 * 1024
CHUNK_LIMIT = 90 * 1024 * 1024
SITE_LIMIT = 1_000_000_000
FILE_LIMIT = 16_387
META = {"🧾️page.json", "🔣️cohort.json", "🔣️cdn.json"}


def require(value, message):
    if not value:
        raise ValueError(message)


def safe_name(name):
    require(isinstance(name, str) and name and "\\" not in name and ":" not in name and not any(ord(c) < 32 for c in name), "Invalid relative file name")
    path = PurePosixPath(name)
    require(not path.is_absolute() and all(part not in ("", ".", "..") for part in name.split("/")), "Invalid relative file name")
    require(not any(part in (".git", ".github") for part in path.parts), "Pages artifact excludes Git metadata")
    return path


def file_hash(path):
    digest = hashlib.sha256()
    count = 0
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(BLOCK), b""):
            digest.update(block)
            previous = count
            count += len(block)
            if count // CHUNK > previous // CHUNK:
                print(f"Verifying {path.name}: {count} bytes", flush=True)
    return count, digest.hexdigest()


def inventory(root, limit=FILE_LIMIT):
    require(root.is_dir() and not root.is_symlink(), "Physical export directory required")
    files = {}
    for directory, dirs, names in os.walk(root, followlinks=False):
        base = Path(directory)
        for name in dirs:
            require(not (base / name).is_symlink(), "Symlink refused")
        for name in names:
            path = base / name
            require(not path.is_symlink() and path.is_file() and path.stat().st_nlink == 1, "Physical single-link file required")
            relative = path.relative_to(root).as_posix()
            safe_name(relative)
            files[relative] = path
            require(len(files) <= limit, "Pages file count exceeds bounded inventory")
    return files


def read_json(path):
    require(path.stat().st_size <= 16 * 1024 * 1024, "Metadata too large")
    return json.loads(path.read_text(encoding="utf-8"))


def verify_export(root):
    files = inventory(root)
    require(META <= files.keys(), "Pages export metadata missing")
    require(sum(path.stat().st_size for path in files.values()) <= SITE_LIMIT, "Pages site exceeds 1,000,000,000 raw bytes")
    require(all(files[name].stat().st_size <= 16 * 1024 * 1024 for name in ("🔣️cohort.json", "🧾️page.json")), "Metadata too large")
    cohort_bytes = files["🔣️cohort.json"].read_bytes()
    page_bytes = files["🧾️page.json"].read_bytes()
    cohort, page, descriptor = json.loads(cohort_bytes), json.loads(page_bytes), read_json(files["🔣️cdn.json"])
    mode = cohort.get("mode")
    require(mode in ("prototype", "release") and page.get("mode") == descriptor.get("mode") == mode, "Export mode mismatch")
    require(cohort.get("version") == page.get("version") == descriptor.get("version") == 1 and page.get("family") == "play", "Invalid export metadata")
    require(cohort.get("pages") == [{"family": "play", "manifestSha256": hashlib.sha256(page_bytes).hexdigest()}], "Cohort mismatch")
    require(descriptor.get("cohortSha256") == hashlib.sha256(cohort_bytes).hexdigest(), "CDN cohort mismatch")
    families = descriptor.get("families")
    require(isinstance(families, list) and len(families) == 1 and families[0].get("family") == "play" and families[0].get("directory") == ".", "Single-host descriptor required")
    members = page.get("files")
    require(isinstance(members, list), "Page files required")
    expected = {}
    for row in members:
        require(isinstance(row, dict) and set(row) == {"path", "bytes", "sha256"}, "Invalid page file record")
        name = row["path"]
        safe_name(name)
        require(name not in expected and name not in META and type(row["bytes"]) is int and row["bytes"] >= 0 and isinstance(row["sha256"], str) and len(row["sha256"]) == 64, "Invalid page file record")
        expected[name] = (row["bytes"], row["sha256"])
    require(set(files) == set(expected) | META, "Export file roster mismatch")
    require({"index.html", "CNAME", ".nojekyll"} <= set(expected), "Site entry missing")
    require(files["CNAME"].stat().st_size <= 4096, "Host name file too large")
    require(files["CNAME"].read_text(encoding="utf-8").strip() == families[0].get("host"), "Host mismatch")
    output, total = [], 0
    for name in sorted(files):
        size, digest = file_hash(files[name])
        if name in expected:
            require((size, digest) == expected[name], "Export file digest mismatch: " + name)
        total += size
        require(total <= SITE_LIMIT, "Pages site exceeds 1,000,000,000 raw bytes")
        output.append({"path": name, "bytes": size, "sha256": digest})
    return mode, output, total


def pack(source, destination, chunk_bytes=CHUNK, git_limit=GIT_LIMIT):
    require(not source.is_symlink(), "Physical export directory required")
    source, destination = source.resolve(), destination.resolve()
    require(source != destination and source not in destination.parents and destination not in source.parents, "Export and package must be disjoint")
    require(0 < chunk_bytes <= CHUNK and 0 < git_limit <= GIT_LIMIT, "Invalid chunk or Git limit")
    mode, rows, total = verify_export(source)
    if all(row["bytes"] <= git_limit for row in rows):
        print("All raw files fit: use regular branch publishing.")
        return False
    require(not destination.exists(), "Package destination already exists")
    destination.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".pages-package-", dir=destination.parent))
    try:
        for index, row in enumerate(rows):
            parts, digest = [], hashlib.sha256()
            with (source / Path(*safe_name(row["path"]).parts)).open("rb") as stream:
                left = row["bytes"]
                while left:
                    length = min(left, chunk_bytes)
                    name = f"payload/{index:08d}/{len(parts):08d}.gz"
                    target = staging / name
                    target.parent.mkdir(parents=True, exist_ok=True)
                    part_hash = hashlib.sha256()
                    with target.open("xb") as raw, gzip.GzipFile(filename="", mode="wb", fileobj=raw, compresslevel=6, mtime=0) as encoded:
                        remaining = length
                        while remaining:
                            block = stream.read(min(BLOCK, remaining))
                            require(block, "Source shortened during packaging")
                            digest.update(block)
                            part_hash.update(block)
                            encoded.write(block)
                            remaining -= len(block)
                    require(target.stat().st_size < CHUNK_LIMIT, "Compressed chunk exceeds Git-safe limit")
                    parts.append({"path": name, "bytes": length, "sha256": part_hash.hexdigest()})
                    print(f"Packing {row['path']}: {row['bytes'] - left + length}/{row['bytes']} bytes", flush=True)
                    left -= length
                require(not stream.read(1) and digest.hexdigest() == row["sha256"], "Source changed during packaging")
            row["parts"] = parts
        manifest = {"version": 1, "mode": mode, "bytes": total, "files": rows}
        (staging / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n", encoding="utf-8")
        require((staging / "manifest.json").stat().st_size < CHUNK_LIMIT, "Package manifest exceeds Git-safe limit")
        os.rename(staging, destination)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    print(f"Packaged {len(rows)} files, {total} raw bytes, mode {mode}.")
    return True


def restore(package, destination):
    require(not package.is_symlink(), "Physical package directory required")
    package, destination = package.resolve(), destination.resolve()
    require(package != destination and package not in destination.parents and destination not in package.parents, "Package and destination must be disjoint")
    require(not destination.exists(), "Restore destination already exists")
    package_files = inventory(package, 65_536)
    manifest_path = package_files.get("manifest.json")
    require(manifest_path is not None, "Package manifest missing")
    manifest = read_json(manifest_path)
    require(set(manifest) == {"version", "mode", "bytes", "files"} and manifest["version"] == 1 and manifest["mode"] in ("prototype", "release"), "Invalid package manifest")
    rows = manifest["files"]
    require(isinstance(rows, list) and len(rows) <= FILE_LIMIT and type(manifest["bytes"]) is int and 0 <= manifest["bytes"] <= SITE_LIMIT, "Invalid package size")
    destination.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".pages-restore-", dir=destination.parent))
    seen, used, total = set(), {"manifest.json"}, 0
    try:
        for index, row in enumerate(rows):
            require(isinstance(row, dict) and set(row) == {"path", "bytes", "sha256", "parts"}, "Invalid package file record")
            name = row["path"]
            path = safe_name(name)
            require(name not in seen and type(row["bytes"]) is int and 0 <= row["bytes"] <= SITE_LIMIT and isinstance(row["sha256"], str) and len(row["sha256"]) == 64 and isinstance(row["parts"], list), "Invalid package file")
            seen.add(name)
            output = staging.joinpath(*path.parts)
            require(len(str(output)) <= 256, "Restored path exceeds 256 characters")
            output.parent.mkdir(parents=True, exist_ok=True)
            digest, size = hashlib.sha256(), 0
            with output.open("xb") as writer:
                for part_index, part in enumerate(row["parts"]):
                    require(isinstance(part, dict) and set(part) == {"path", "bytes", "sha256"}, "Invalid package part")
                    expected = f"payload/{index:08d}/{part_index:08d}.gz"
                    require(part["path"] == expected and expected in package_files and expected not in used and type(part["bytes"]) is int and 0 < part["bytes"] <= CHUNK and isinstance(part["sha256"], str) and len(part["sha256"]) == 64, "Invalid package part")
                    require(package_files[expected].stat().st_size < CHUNK_LIMIT, "Compressed part exceeds Git-safe limit")
                    used.add(expected)
                    part_digest, part_size = hashlib.sha256(), 0
                    with gzip.open(package_files[expected], "rb") as reader:
                        for block in iter(lambda: reader.read(BLOCK), b""):
                            size += len(block)
                            part_size += len(block)
                            require(size <= row["bytes"] and part_size <= part["bytes"] and total + size <= SITE_LIMIT, "Expanded package exceeds declared size")
                            writer.write(block)
                            digest.update(block)
                            part_digest.update(block)
                    require(part_size == part["bytes"] and part_digest.hexdigest() == part["sha256"], "Package part checksum mismatch")
                    print(f"Restoring {name}: {size}/{row['bytes']} bytes", flush=True)
            require(size == row["bytes"] and digest.hexdigest() == row["sha256"], "Restored file checksum mismatch")
            total += size
        require(total == manifest["bytes"] and used == set(package_files), "Package inventory mismatch")
        mode, verified, verified_total = verify_export(staging)
        require(mode == manifest["mode"] and verified_total == total and [{k: row[k] for k in ("path", "bytes", "sha256")} for row in rows] == verified, "Restored export mismatch")
        os.rename(staging, destination)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    print(f"Restored and verified {len(rows)} files, {total} raw bytes, mode {mode}.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("pack", "restore"):
        command = commands.add_parser(name)
        command.add_argument("source", type=Path)
        command.add_argument("destination", type=Path)
    args = parser.parse_args()
    (pack if args.command == "pack" else restore)(args.source, args.destination)


if __name__ == "__main__":
    main()
