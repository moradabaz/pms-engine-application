# Reviewed source repositories

| Source | Revision | Initial use |
| --- | --- | --- |
| https://github.com/moradabaz/pms-price-engine | f7c6ccb33f932273c257991885ff7586e62909a3 | Contracts and adapted DDL for costs, owners, strategies and segments |
| https://github.com/moradabaz/pms-semantic-layer | b9bb6ab2d13f28b9cd3817baa6898278427c404c | Reservation model and overlap constraint |

No root LICENSE file was identified in either repository during the review. Verify redistribution rights before publishing adapted code. The current application does not download the repositories at startup.

The pinned engine revision does not track `uv.lock`. `infra/engine/uv.lock` records the previously resolved workspace lockfile (SHA-256 `9458a01ea33ed653da83877a2dffb1cf33aa40d4a49011934fc6e5c3aa17388a`), verified against the pinned checkout with `uv lock --check` offline. The preparation script copies it into the ignored checkout and refuses to replace a different existing lock. Review dependency provenance and licensing before redistribution.
