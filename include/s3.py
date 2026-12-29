"""Copy folders between S3 and the local disk."""

from pathlib import Path


def list_objects(s3, bucket: str, prefix: str) -> dict[str, dict]:
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
    return {o["Key"]: o for page in pages for o in page.get("Contents", [])}


def download_changed(s3, bucket: str, prefix: str, folder: Path) -> tuple[int, int]:
    """Download new and changed files only. Returns (downloaded, total)."""
    objects = list_objects(s3, bucket, prefix)
    downloaded = 0
    for key, info in objects.items():
        path = folder / key.removeprefix(prefix)
        changed_at = info["LastModified"].timestamp()
        if path.exists() and path.stat().st_mtime >= changed_at:
            continue
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".part")
        s3.download_file(bucket, key, str(tmp))
        tmp.replace(path)
        downloaded += 1
    return downloaded, len(objects)


def upload_folder(s3, bucket: str, folder: Path, prefix: str) -> int:
    """Make the S3 prefix equal to the folder: upload everything, then remove leftovers."""
    old = set(list_objects(s3, bucket, prefix))
    new = set()
    for path in sorted(folder.rglob("*.parquet")):
        key = prefix + path.relative_to(folder).as_posix()
        s3.upload_file(str(path), bucket, key)
        new.add(key)
    for key in old - new:
        s3.delete_object(Bucket=bucket, Key=key)
    return len(new)
