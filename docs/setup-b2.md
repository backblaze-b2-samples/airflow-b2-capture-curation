# Set up Backblaze B2

This sample needs one private bucket and the application key below. Backblaze's docs cover
the generic steps: [Create and Manage Buckets](https://www.backblaze.com/docs/cloud-storage-create-and-manage-buckets),
[Create and Manage App Keys](https://www.backblaze.com/docs/cloud-storage-create-and-manage-app-keys)
and [Install the B2 Command-Line Tool](https://www.backblaze.com/docs/cloud-storage-command-line-tools).

Set the root prefix for this sample's objects before creating the key, and export it again in
each new terminal:

```bash
export B2_SAMPLE_ROOT=airflow-b2-capture-curation/my-first-run/
```

**Keys work only for the root prefix they were created for.** If you change `B2_SAMPLE_ROOT`,
B2 refuses the sample's requests with `AccessDenied`: create a new key for the new value.
`B2_SAMPLE_ROOT` exists only in your shell for these docs and Docker Compose; it is not a
`.env` variable.

Below, `<bucket>` is your bucket name.

## Keys

| Variables | Capabilities | File name prefix | Used for |
|---|---|---|---|
| `B2_APPLICATION_KEY_ID`, `B2_APPLICATION_KEY` | `listBuckets`, `listFiles`, `readFiles`, `writeFiles`, `deleteFiles` | `$B2_SAMPLE_ROOT` | One key for the CLI, the DAG's `S3Hook` and Airflow remote logging: upload captures, list and read `raw/`, copy to `raw/quarantine/` and `datasets/`, write `staging/`, manifests and task logs, delete this run's staging files, and `cleanup` |

Copy `.env.example` to `.env` and set the key ID and secret, plus `B2_BUCKET_NAME` and
`B2_REGION` (the part of the bucket's Endpoint between `s3.` and `.backblazeb2.com`, for
example `us-west-004`). The sample derives the endpoint `https://s3.<B2_REGION>.backblazeb2.com`
from it, for its own client and for the Airflow connection.

## Web console

Create the bucket as **Private**. Then open Application Keys, click Add a New Application Key
and fill in:

### airflow-capture-curation

| Field | Value |
|---|---|
| App key name | `airflow-capture-curation` |
| Allow Access to Bucket(s) | `<bucket>` |
| Allow List All Bucket Names | off |
| Access type | Read and Write |
| File name prefix | your `B2_SAMPLE_ROOT` value |
| Duration (seconds) | optional: the key expires after it |

Click Create New Key and copy the key ID and the secret right away: the console shows the
secret only once.

Backblaze's docs do not say which capabilities each access type grants, so a console key may
lack `deleteFiles`, which `cleanup` and the removal of staging files need. Check a console-made
key with `b2 key list --long` and recreate it with the CLI if it does not match the table.

## B2 CLI

Authorize the CLI with your master application key, once, for this setup only; the sample
itself uses only the key above. In the web console, under B2 Cloud Storage, click Application
Keys: the Master Application Key section has the Generate New Master Application Key button.
The console shows the master key only when it is generated, so use the key ID and key you
saved. **Generating a new master key invalidates the previous one**, so anything still using
the old one stops working.

Run these where `B2_APPLICATION_KEY_ID` and `B2_APPLICATION_KEY` are unset (a new terminal,
not one that loaded this sample's `.env`): the `b2` CLI reads the same variables and would
silently act with the sample's narrow key.

`b2 account authorize` prompts for the key ID and key, which keeps them out of shell history:

```bash
b2 account authorize
```

Create the bucket, once:

```bash
b2 bucket create <bucket> allPrivate
```

Then create the key. The command prints the key ID and the secret, shown only once: copy both
into `.env` right away.

The key for the CLI, the DAG and Airflow task logs:

```bash
b2 key create --bucket <bucket> --name-prefix "${B2_SAMPLE_ROOT}" airflow-capture-curation listBuckets,listFiles,readFiles,writeFiles,deleteFiles
```

`b2 key list --long` shows each key's bucket, prefix and capabilities. When setup is done,
`b2 account clear` removes the cached authorization, so the master key is no longer stored on
this machine.

## If it does not work

| What you see | Likely cause | What to do |
|---|---|---|
| `error: B2 refused access (AccessDenied) under <key>` | The prefix the sample uses is not the root the key was created for, or `B2_SAMPLE_ROOT` is not exported in this terminal | Compare `echo "$B2_SAMPLE_ROOT"` with the prefixes `b2 key list --long` shows; pass the root the key was made for, or create a new key for the new value |
| `error: B2 rejected the application key (SignatureDoesNotMatch)` or `(InvalidAccessKeyId)` | In `.env`, the key ID and its secret are swapped, mistyped or from different keys | Copy both values again; if the secret is lost, create the key again, since B2 shows it only once |
| `error: missing B2_APPLICATION_KEY_ID, ...` | `.env` is not filled in, or the command runs from a folder without it | Copy `.env.example` to `.env`, fill in every variable, and run from that folder |
| `error: bucket not found` | `B2_BUCKET_NAME` or `B2_REGION` does not match the bucket | Copy the bucket name and the region from the bucket's Endpoint in the web console |
| A DAG run fails and its task log shows `AccessDenied` | The Airflow processes run with another root prefix than the key's | Start Airflow with `b2-capture-curation airflow --prefix "$B2_SAMPLE_ROOT" ...` (or Docker Compose with `B2_SAMPLE_ROOT` exported) |
| `error: ffmpeg not found on PATH` | FFmpeg is not installed | Install FFmpeg (`brew install ffmpeg`, `apt-get install ffmpeg`), which also provides `ffprobe` |
| The `b2` CLI is refused, or acts with an unexpected key | `B2_APPLICATION_KEY_ID` and `B2_APPLICATION_KEY` are exported in this shell, and the CLI uses them instead of the master key | Open a new terminal, or run `unset B2_APPLICATION_KEY_ID B2_APPLICATION_KEY`, then `b2 account authorize` again |
| `no such file or directory` after pasting a command | A placeholder such as `<bucket>` was pasted without your value | Replace every `<...>` with your own value |
