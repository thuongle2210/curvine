# Vendored Compio sources

This directory contains the MIT-licensed source of `compio-driver 0.12.4` and
`compio-runtime 0.12.5`, matching the crates selected by `compio 0.19.1`.

The linked-submission implementation is sourced from the
`feat/support-io-link` branch of `thuongle2210/compio` at commit
`1a2c4ae291791b88d6e836e2dce84114850f3f4d`. The branch is based on Compio
upstream's release commit `13d8476` and provides the following narrow io_uring
capability:

- atomically enqueue two supported SQEs with `IOSQE_IO_LINK` on the first SQE;
- reject the pair before submission when either operation cannot use io_uring;
- retain one future over both operations until both CQEs are terminal;
- propagate known pre-submission rejection separately from per-operation CQE
  results.

The root Cargo manifest patches the published crates to these local sources.
Do not update these copies independently of the lockfile's Compio versions.
