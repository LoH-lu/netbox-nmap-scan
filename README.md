# NetBox Nmap Scan

NetBox Nmap Scan is a long-running scheduler that discovers hosts in eligible NetBox prefixes and updates their IP address records. It scans prefixes only when their next scan is due, keeps per-prefix scan history, and imports the latest results back into NetBox.

> **Before the first run:** A prefix with no scan history is immediately due, and there is no dry-run mode. The first cycle can scan every eligible active prefix and write discovered addresses to NetBox. Review the active prefixes, enable `use_scanrm_cf`, and set the `Disable Automatic Scanning` Prefix custom field (`scanrm`) on prefixes to exclude. Confirm the NetBox write permissions, and scan only authorized ranges before starting. Exclusions apply to individual prefix records: if an eligible aggregate overlaps an excluded child prefix, the aggregate can still scan that address range. Exclude or adjust the aggregate too. For a cautious rollout, leave only a small test prefix eligible and set `scan_max_workers = 1`.

## Quick start

1. Install Python 3.12+ and Nmap, and create a NetBox API token with access to read prefixes and create/update IP addresses.
2. Configure `var.ini` as described below. Keep the token private.
3. Install dependencies and start the scheduler:

   ```bash
   python -m venv .venv
   . .venv/bin/activate
   python -m pip install -r requirements.txt
   python main.py
   ```

   On Windows, activate with `.venv\Scripts\Activate.ps1` instead.

Stop the scheduler with **Ctrl+C**. It checks prefixes repeatedly and sleeps between cycles; it is not a one-shot scan command.

## NetBox setup

### Migrating from older versions

Older versions excluded prefixes tagged `Disable Automatic Scanning`. This version no longer checks that tag. For every prefix that should remain excluded, set the boolean Prefix custom field `scanrm` (label: `Disable Automatic Scanning`) to `true`, and ensure `use_scanrm_cf = true` in `var.ini`. A prefix that only retains the old tag may now be scanned if it is otherwise eligible. After verifying the custom-field values, you can remove the old tag.

Create or use this tag:

| Tag | Purpose |
|---|---|
| `autoscan` | Marks IP addresses created by the scanner. |

Optional custom fields on **Prefix** records:

| Field name | Type / value | Effect |
|---|---|---|
| `scanrm` (label: `Disable Automatic Scanning`) | Boolean | When `use_scanrm_cf = true`, a truthy value excludes that prefix from scanning. |
| `scaninterval` | Positive integer, hours | When `per_prefix_scan_interval = true`, overrides the global interval for that prefix. |

Custom field on **IP Address** records:

| Field name | Default | Purpose |
|---|---|---|
| `scantime` | `enable_scantime = true` when unset | Stores the scan timestamp. Use a field type that accepts the timestamp string written by the importer. |

The scanner's code default for `enable_scantime` is `true`. Setting it to `false` leaves the timestamp blank, but the importer still includes the `scantime` key in NetBox custom-field writes. Disabling timestamps alone may therefore not let you omit this field; define it in NetBox, or change and test the importer before running without it.

The scheduler considers a prefix eligible when its status is `active`, it does not have the exclusion tag, and any enabled custom-field rules allow it. The API token must also have the permissions required to read prefixes and create/update IP address records and their tags.

## Configuration

Edit `var.ini` in the project directory. For example:

```ini
[credentials]
url = https://netbox.example.org
token = REPLACE_WITH_NETBOX_API_TOKEN

[scan_options]
enable_dns = true
enable_scantime = true
scan_interval_hours = 4
per_prefix_scan_interval = false
use_scanrm_cf = false
scheduler_sleep_seconds = 300
scan_max_workers = 5
nmap_results_keep_last = 4

[logging]
log_dir = logs
backup_count = 14
root_level = DEBUG
file_level = INFO
console_level = INFO
```

Never commit or bake a real token into an image.

| Option | Code default | Meaning |
|---|---:|---|
| `enable_dns` | `true` | Enables Nmap DNS resolution; set `false` to disable reverse DNS lookups. |
| `enable_scantime` | `true` | Adds the scan time to each discovered IP record. |
| `scan_interval_hours` | `4` | Default minimum interval between scans of the same prefix. |
| `per_prefix_scan_interval` | `false` | Uses a valid positive `scaninterval` prefix custom field as an override. |
| `use_scanrm_cf` | `false` | Uses the `scanrm` prefix custom field to exclude prefixes. |
| `scheduler_sleep_seconds` | `300` | Delay between scheduler cycles. |
| `scan_max_workers` | `5` | Maximum concurrent prefix scans and NetBox import workers. |
| `nmap_results_keep_last` | `4` | Number of recent scan CSVs retained per prefix. |
| `[logging]` settings | `logs`; 14 backups; root DEBUG, file/console INFO | Control the log directory, daily log retention, and log levels. |

The scheduler enforces these minimums: `scan_interval_hours` 1 hour, `scheduler_sleep_seconds` 5 seconds, `scan_max_workers` 1, and `nmap_results_keep_last` 2. Invalid or non-positive per-prefix `scaninterval` values are ignored in favor of the global interval. Values in your `var.ini` override the code defaults.

The scheduler runs Nmap host discovery (`-sn`), processes results against the previous scan, then imports the resulting IP addresses into NetBox. Hosts absent from the latest scan but present in the previous scan are marked deprecated. Scans are concurrent, so set `scan_max_workers` to suit the server and NetBox API capacity.

## Files and logs

`PREFIXES/` stores `prefix.info` and timestamped Nmap result CSVs. Folder names replace `/` and `:` in a prefix with `_`, then append `__<vrf>` only when the prefix has a VRF other than `N/A`. For example:

| Prefix and VRF | Folder name |
|---|---|
| `192.0.2.0/24`, no VRF | `192.0.2.0_24` |
| `192.0.2.0/24`, VRF `corp` | `192.0.2.0_24__corp` |

If distinct prefix/VRF records would map to the same sanitized folder, the scheduler logs the collision and skips those records rather than sharing their history. Resolve the naming collision before expecting those prefixes to scan.

- `logs/` stores the scheduler and module logs, rotated daily according to `[logging]`.
- `ipam_addresses.pending.csv` stores computed import work until every row is successfully applied in NetBox. The scheduler retries it each cycle and does not rescan that prefix while the file remains.
- Old scan CSVs are removed according to `nmap_results_keep_last`.

Keep `PREFIXES/` between restarts; it contains the history used to decide when a prefix is due and which addresses have become deprecated.

The Docker example mounts `/app/logs`, matching the default relative setting `log_dir = logs`. If you change `log_dir`, mount a persistent volume at the resolved path: relative values resolve under `/app`, while absolute values are used as written. Otherwise, logs written outside `/app/logs` will not be preserved by the example volume.

## Docker

The image is built from the **local checkout**, so it includes the code in this directory rather than fetching a GitHub tag during the build. `var.ini` is intentionally excluded from the image and must be mounted at runtime.

```bash
docker build -t netbox-nmap-scan:local .
docker volume create netbox-nmap-prefixes
docker volume create netbox-nmap-logs

docker run -d \
  --name netbox-nmap-scan \
  --restart unless-stopped \
  --network host \
  --mount type=bind,src=/absolute/path/to/var.ini,dst=/app/var.ini,readonly \
  --mount type=volume,source=netbox-nmap-prefixes,target=/app/PREFIXES \
  --mount type=volume,source=netbox-nmap-logs,target=/app/logs \
  netbox-nmap-scan:local
```

Replace `/absolute/path/to/var.ini` with the full path to your config file. The example uses host networking on Linux so Nmap can use the host's network routes; host networking shares the host network namespace. Make sure the container can reach both NetBox and the prefixes you intend to scan. Docker Desktop networking differs from Linux host networking, so verify reachability for your platform.

The named volumes preserve scan history and logs when the container is recreated. The image runs Nmap as root to support host discovery; restrict its network access and protect the mounted config file. Follow logs with `docker logs -f netbox-nmap-scan`.

The image sets `STOPSIGNAL SIGINT` so Docker sends Python the signal that enters the scheduler's `KeyboardInterrupt` cleanup path. The scheduler waits for all scans already submitted to its worker pool; an Nmap scan can take up to 300 seconds, and queued prefixes can make shutdown take longer. On Linux, Docker's default stop timeout is commonly 10 seconds, which may be too short. Stop the container with an unbounded wait:

```bash
docker stop --timeout=-1 netbox-nmap-scan
```

This waits until the scheduler exits and may therefore wait indefinitely. If you choose a finite `--timeout`, allow enough time for the submitted scan batch to finish; when the timeout expires Docker sends `SIGKILL`, which can leave incomplete scan history.

## Security notes

- Keep `var.ini` readable only by the service operator and never include a real token in source control or an image.
- The current NetBox connection code disables TLS certificate verification. Use only a trusted network until certificate verification is enabled and configured with the appropriate CA.
- Only scan network ranges you are authorized to assess.

## Contributing and support

Contributions and issue reports are welcome: [repository issues](https://github.com/LoH-lu/netbox-nmap-scan/issues). See the [project wiki](https://github.com/LoH-lu/netbox-nmap-scan/wiki) for additional guidance.
