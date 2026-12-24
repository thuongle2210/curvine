# Phase 6.1 Configs

The checked-in TOML files are templates with `{{PLACEHOLDER}}` values. Runtime addresses and host paths are not stored in Git.

## Render

```bash
python3 render_configs.py \
  --server-private-ip "$SERVER_PRIVATE_IP" \
  --bench-root "$PHASE6_ROOT" \
  --data-dir "$SERVER_DATA_DIR" \
  --meta-dir "$SERVER_META_DIR" \
  --net-interface ens5 \
  --worker-cores 2 \
  --worker-threads 8 \
  --output ../../../../../../tmp/phase6-1-conf
```

Do not render into this source directory unless the output will be reviewed for sensitive values. The repository `.gitignore` excludes common local-render names, but that is defense in depth, not a publication gate.

## Lanes

- `server-compio-buffered.template.toml`: Compio READ + memory-backed response;
- `server-compio-splice.template.toml`: Compio file-to-pipe/socket splice;
- `server-tokio-buffered.template.toml`: Tokio LocalFile read + memory response;
- `server-tokio-sendfile.template.toml`: Tokio LocalFile read + sendfile response;
- `client.template.toml`: one FUSE/client config; render `16KB` or `256KB`.

## Fixed controls

```toml
io_stage_metrics_enabled = false
block_checksum = false
block_checksum_verify = false
enable_splice = false
read_parallel = 1
read_pipeline_depth = 1
enable_read_ahead = false
```

Compio controls:

```toml
compio_ring_capacity = 4096
compio_event_interval = 128
compio_max_read_ops_per_shard = 256
compio_max_read_bytes_per_shard = "256MB"
```

The legacy `enable_splice` setting is deliberately independent from `compio_splice_read`.
