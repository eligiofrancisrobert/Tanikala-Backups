
import json
import os
import time
import urllib.parse
import urllib.request
import zipfile

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory


SUPABASE_URL = os.environ["SUPABASE_URL"].rstrip("/")
SERVICE_ROLE_KEY = os.environ["SUPABASE_SERVICE_ROLE_KEY"]

BUCKETS = [
    "crop-monitoring-photos",
    "farm-action-evidence",
    "farm-images",
    "registration-documents",
    "supplier-product-photos",
    "warehouse-inventory-photos",
]

OUTPUT_DIR = Path(
    os.environ.get("STORAGE_OUTPUT_DIR", "backups/storage")
)

PAGE_SIZE = 100
MAX_WORKERS = 4
MAX_RETRIES = 3

def api_request(url, method="GET", body=None):
    headers = {
        "apikey": SERVICE_ROLE_KEY,
        "Authorization": f"Bearer {SERVICE_ROLE_KEY}",
    }

    data = None

    if body is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(body).encode("utf-8")

    last_error = None

    for attempt in range(1, MAX_RETRIES + 1):
        request = urllib.request.Request(
            url,
            data=data,
            headers=headers,
            method=method,
        )

        try:
            with urllib.request.urlopen(request, timeout=180) as response:
                return response.read()

        except Exception as error:
            last_error = error

            if attempt < MAX_RETRIES:
                time.sleep(attempt * 2)

    raise RuntimeError(
        f"Storage API request failed after {MAX_RETRIES} attempts: "
        f"{last_error}"
    )


def list_objects(bucket, prefix=""):
    offset = 0

    while True:
        url = (
            f"{SUPABASE_URL}/storage/v1/object/list/"
            f"{urllib.parse.quote(bucket, safe='')}"
        )

        body = {
            "prefix": prefix,
            "limit": PAGE_SIZE,
            "offset": offset,
            "sortBy": {
                "column": "name",
                "order": "asc",
            },
        }

        response = api_request(url, method="POST", body=body)
        items = json.loads(response.decode("utf-8"))

        if not isinstance(items, list):
            raise RuntimeError(
                f"Unexpected listing response for bucket {bucket}"
            )

        for item in items:
            yield item

        if len(items) < PAGE_SIZE:
            break

        offset += len(items)


def build_object_path(prefix, name):
    if name.startswith(prefix):
        path = name
    else:
        path = f"{prefix}{name}"

    path = path.lstrip("/")
    safe_path = PurePosixPath(path)

    if (
        safe_path.is_absolute()
        or ".." in safe_path.parts
        or not safe_path.parts
    ):
        raise RuntimeError(f"Unsafe Storage object path: {path}")

    return safe_path.as_posix()


def collect_bucket_objects(bucket):
    collected = []
    visited_prefixes = set()

    def walk(prefix=""):
        if prefix in visited_prefixes:
            return

        visited_prefixes.add(prefix)

        for item in list_objects(bucket, prefix):
            name = item.get("name")

            if not name:
                continue

            object_path = build_object_path(prefix, name)

            # Supabase Storage folder entries have no object ID.
            if item.get("id") is None:
                walk(object_path.rstrip("/") + "/")
                continue

            collected.append({
                "bucket": bucket,
                "path": object_path,
                "metadata": item.get("metadata") or {},
                "created_at": item.get("created_at"),
                "updated_at": item.get("updated_at"),
            })

    walk()

    return collected


def download_object(item, destination):
    bucket = item["bucket"]
    object_path = item["path"]

    encoded_path = urllib.parse.quote(object_path, safe="/")

    url = (
        f"{SUPABASE_URL}/storage/v1/object/"
        f"{urllib.parse.quote(bucket, safe='')}/{encoded_path}"
    )

    data = api_request(url)

    expected_size = item["metadata"].get("size")

    if expected_size is not None and len(data) != int(expected_size):
        raise RuntimeError(
            f"File size mismatch: {bucket}/{object_path}. "
            f"Expected {expected_size}, received {len(data)}."
        )

    target = destination.joinpath(
        bucket,
        *PurePosixPath(object_path).parts,
    )

    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(data)

    return {
        "bucket": bucket,
        "path": object_path,
        "size": len(data),
        "mime_type": item["metadata"].get("mimetype"),
        "created_at": item["created_at"],
        "updated_at": item["updated_at"],
    }


def main():
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    print("Starting Tanikala Storage backup...")

    all_objects = []

    for bucket in BUCKETS:
        print(f"Listing bucket: {bucket}")

        objects = collect_bucket_objects(bucket)

        print(f"Found {len(objects)} files in {bucket}")

        all_objects.extend(objects)

    print(f"Total files discovered: {len(all_objects)}")

    if not all_objects:
        raise RuntimeError(
            "No Storage files were discovered. "
            "Backup will not be marked successful."
        )

    downloaded = []
    total_size = 0

    with TemporaryDirectory(prefix="tanikala-storage-") as temp:
        staging = Path(temp)

        print("Downloading Storage objects...")

        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = [
                executor.submit(download_object, item, staging)
                for item in all_objects
            ]

            for future in as_completed(futures):
                result = future.result()

                downloaded.append(result)
                total_size += result["size"]

                print(
                    f"Downloaded {result['bucket']}/"
                    f"{result['path']} ({result['size']} bytes)"
                )

        downloaded.sort(
            key=lambda item: (item["bucket"], item["path"])
        )

        manifest = {
            "backup_created_at": datetime.now(
                timezone.utc
            ).isoformat(),
            "bucket_count": len(BUCKETS),
            "file_count": len(downloaded),
            "total_size_bytes": total_size,
            "buckets": BUCKETS,
            "files": downloaded,
        }

        manifest_path = staging / "manifest.json"

        manifest_path.write_text(
            json.dumps(manifest, indent=2),
            encoding="utf-8",
        )

        timestamp = datetime.now(timezone.utc).strftime(
            "%Y%m%d-%H%M%S"
        )

        archive_path = OUTPUT_DIR / (
            f"tanikala-storage-{timestamp}.zip"
        )

        print("Creating Storage archive...")

        with zipfile.ZipFile(
            archive_path,
            mode="w",
            compression=zipfile.ZIP_DEFLATED,
            compresslevel=6,
        ) as archive:

            for file_path in staging.rglob("*"):
                if file_path.is_file():
                    archive.write(
                        file_path,
                        file_path.relative_to(staging).as_posix(),
                    )

        archive_size = archive_path.stat().st_size

        if archive_size <= 0:
            raise RuntimeError("Storage archive is empty.")

        print("Storage backup completed.")
        print(f"Files: {len(downloaded)}")
        print(f"Original size: {total_size} bytes")
        print(f"Archive size: {archive_size} bytes")
        print(f"Archive: {archive_path}")


if __name__ == "__main__":
    main()
