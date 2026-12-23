# Bulk GCS bucket relocation

Relocate many Google Cloud Storage buckets from one location to another in a
single run. The script lists buckets in a project, selects those whose current
location matches `--source-location`, and starts a Cloud Storage bucket
relocation to `--target-location`. Dry-run is the default: it validates each
move without copying data.

## Table of contents

- [Overview](#overview)
  - [GCP tools and APIs](#gcp-tools-and-apis)
- [Requirements](#requirements)
- [Usage](#usage)
- [Command-line options](#command-line-options)
- [Adopting in-progress operations](#adopting-in-progress-operations)
- [Interrupt behavior](#interrupt-behavior)
- [Cost warning](#cost-warning)
  - [Bucket Move Bytes Moved Charges](#bucket-move-bytes-moved-charges)
  - [Network Data Transfer GCP Inter Region](#network-data-transfer-gcp-inter-region)

## Overview

This tool is a command-line wrapper around [Cloud Storage bucket relocation](https://cloud.google.com/storage/docs/bucket-relocation/overview).
It is meant for bulk moves, such as shifting every bucket in the `US`
multi-region into `us-central1`.

For each selected bucket the script:

1. Lists buckets in the given project, optionally filtered by name prefix.
2. Skips buckets that are already in the target location or are not in the
   source location.
3. Starts a relocation, or adopts an unfinished relocation that is already
   running. See [Adopting in-progress operations](#adopting-in-progress-operations).
4. Polls the long-running operation until it finishes.
5. When the relocation path requires write downtime, submits the final
   synchronization (write-lock) step once the copy is ready.

`--apply` also raises a bucket's soft-delete retention to 7 days when it is
missing or shorter. That minimum is required for relocations with write
downtime. Dry-run reports the change and does not update the bucket.

On interrupt (for example Ctrl+C), queued buckets are not started. In-progress
relocation operations are allowed to finish. See [Interrupt behavior](#interrupt-behavior).

### GCP tools and APIs

The script uses:

- **Cloud Storage JSON API** for `buckets.relocate`, relocation operation
  status, and `advanceRelocateBucket` when a write lock is required. The
  Python client library does not wrap bucket relocation, so those calls go
  through authenticated HTTPS.
- **`google-cloud-storage`** to list buckets in the project and read each
  bucket's location.
- **Application Default Credentials** (`gcloud auth application-default login`)
  to authenticate both the client library and the JSON API session.
- **Storage Intelligence**, which must already be configured for the project.
  Bucket relocation is a Storage Intelligence feature. This script does not
  enable Storage Intelligence or remove bucket tags.

Required IAM permissions: `storage.buckets.list`, `storage.buckets.get`,
`storage.buckets.update`, `storage.buckets.relocate`,
`storage.bucketOperations.get`, `storage.objects.list`, and
`storage.objects.get`. The Storage Admin role covers these.

## Requirements

- Python 3.9 or later
- Google Cloud credentials with the permissions above
- Storage Intelligence configured for the project
- Bucket tags removed when the relocation path requires it

Install dependencies:

```bash
pip install -r requirements.txt
```

Authenticate:

```bash
gcloud auth application-default login
```

## Usage

Preview relocation of the first 10 buckets in the source location:

```bash
python bulk_gcs_relocation.py --project MY_PROJECT --source-location US --target-location us-central1 --limit 10 --verbose
```

Relocate every bucket in the source location:

```bash
python bulk_gcs_relocation.py --project MY_PROJECT --source-location US --target-location us-central1 --apply
```

Apply with an explicit worker count, poll interval, and JSON audit log:

```bash
python bulk_gcs_relocation.py --project MY_PROJECT --source-location US --target-location us-central1 --apply --workers 8 --poll-interval 60 --output-json results.jsonl
```

Relocate specific buckets:

```bash
python bulk_gcs_relocation.py --project MY_PROJECT --source-location US --target-location us-central1 --apply --buckets my-bucket-a,my-bucket-b
```

Skip bucket names listed in a file (one name per line):

```bash
python bulk_gcs_relocation.py --project MY_PROJECT --source-location US --target-location us-central1 --apply --exclude-file buckets-to-skip.txt
```

Relocate only the bucket names listed in a file:

```bash
python bulk_gcs_relocation.py --project MY_PROJECT --source-location US --target-location us-central1 --apply --include-file buckets-to-move.txt
```

List only buckets whose names start with a prefix:

```bash
python bulk_gcs_relocation.py --project MY_PROJECT --source-location US --target-location us-central1 --list-prefix logs-
```

## Command-line options

| Option | Default | Description |
| --- | --- | --- |
| `--project` | required | GCP project ID. |
| `--source-location` | required | Location to relocate buckets from, as Cloud Storage reports it (for example `US`, `EU`, or `us-central1`). |
| `--target-location` | required | Location to relocate buckets to (for example `us-central1`, `US`, or `NAM4`). Must differ from `--source-location`. |
| `--list-prefix` | `""` (empty string) | Prefix used when listing buckets. An empty prefix lists every bucket in the project. |
| `--workers` | CPU core count, or `4` if that cannot be detected | Number of parallel worker processes. GCP limits how many concurrent bucket relocation operations can run (currently 30 concurrent relocations from the same source location in a project). |
| `--poll-interval` | `60` | Seconds between relocation operation status checks. |
| `--dry-run` | enabled | Validate relocation without moving data. This is the default mode. |
| `--apply` | off | Relocate buckets to `--target-location`. Submits the write-lock finalization step once the copy is ready, when that step is required. Mutually exclusive with `--dry-run`. |
| `--buckets` | none | Comma-separated bucket names to relocate. When omitted, every bucket in `--source-location` is considered. |
| `--exclude-file` | none | File of bucket names to exclude, one per line. A `bucket_name` header and blank lines are ignored. |
| `--include-file` | none | File of bucket names to relocate, one per line. Only these buckets are considered. A `bucket_name` header and blank lines are ignored. |
| `--limit` | none | Relocate at most N buckets in `--source-location`. Useful for testing. |
| `--verbose` | off | Print skipped buckets and relocation state in addition to progress. |
| `--output-json` | none | Write per-bucket results as JSON lines to the given path. |
| `-h`, `--help` | | Show help and exit. |

## Adopting in-progress operations

If a selected bucket already has an unfinished relocation operation, the
script adopts that operation instead of starting a new one. This is useful
when a previous run was interrupted, or when a relocation was started outside
this script.

For each bucket, the script lists existing Cloud Storage operations first. If
it finds an unfinished relocate operation, it prints
`adopting BUCKET operation=OPERATION` and continues polling that operation.
When `--apply` is set, an adopted operation still receives the write-lock
finalization step once the copy is ready, if that step is required.

A new relocate is not started while another relocate operation on the same
bucket is unfinished. If Cloud Storage rejects a new relocate because an
operation already exists, the script adopts the unfinished operation and
continues.

Soft-delete retention is raised only before a new relocation starts. Adopting
an operation that is already running does not change the bucket's soft-delete
policy.

## Interrupt behavior

If you interrupt a run with Ctrl+C, or the process receives `SIGTERM`, the
script does not cancel Cloud Storage relocation operations that have already
started.

On the first interrupt, the script:

1. Prints `Interrupted. Queued buckets will not start. Waiting for in-progress relocation operations to complete.`
2. Stops starting buckets that are still queued.
3. Leaves in-progress workers running until each relocation operation finishes.
   That includes polling, and the write-lock finalization step when the
   relocation path requires it.
4. Writes `--output-json` results if that option was set, prints the usual
   summary, and exits with status `130`.

Buckets that never started are reported as skipped with reason `interrupted`.
A second interrupt does not force the remaining workers to stop; the script
continues waiting for in-progress operations.

An interrupt during bucket listing, before any relocation worker starts, exits
immediately.

## Cost warning

Bucket relocation is a billed Cloud Storage operation. Running this script
with `--apply` can move a large amount of data and generate substantial
charges. Dry-run does not copy data, but you should still review the buckets
it would relocate before applying.

The two charges most specific to a relocation are:

### Bucket Move Bytes Moved Charges

Cloud Storage bills a **Bucket Move Bytes Moved Charges** SKU for data
successfully moved to the destination. Current published pricing is **$0.04
per GB** moved. See [Cloud Storage pricing](https://cloud.google.com/storage/pricing)
for the current rate.

### Network Data Transfer GCP Inter Region

Relocation also incurs **Network Data Transfer GCP Inter Region** charges for
moving data from the source location to the destination location, billed per
GB. Transfer pricing depends on the source and destination geography. Some
moves that share a region, such as certain configurable dual-region
relocations, can waive this transfer charge. Check the
[Cloud Storage pricing](https://cloud.google.com/storage/pricing) network
tables for the locations you plan to use.

Other relocation-related charges can include:

- Storage Intelligence fees, because bucket relocation requires Storage
  Intelligence on the source bucket
- One Class A operation per object moved, plus extra Class A operations when
  object metadata changes during the move
- Storage charges in both the source and destination locations while the move
  is in progress
- Inter-region replication charges when the destination is a dual-region or
  multi-region

Retrieval fees and early-deletion fees are not assessed as part of a bucket
relocation. Confirm current SKUs and rates on the Cloud Storage pricing page
before a large `--apply` run.
