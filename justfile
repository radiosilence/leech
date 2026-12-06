# mza — file transfer over BitTorrent, negotiated over SSH

# What CI checks: format, lint with warnings as errors, tests.
check:
    cargo fmt --all -- --check
    cargo clippy --workspace --all-targets --locked -- -D warnings
    cargo test --workspace --locked

# Format
fmt:
    cargo fmt --all

# Install the git hooks
hooks:
    lefthook install

# Install the binary into ~/.cargo/bin
install:
    cargo install --locked --path crates/muzamana

# Write CHANGELOG.md from the fragments in changelog.d/. `--stdout` prints it instead.
changelog *args:
    python3 scripts/changelog.py {{args}}

# Open a release pull request: X.Y.Z, patch, minor or major. Merging it releases.
release version *args:
    scripts/release.sh {{version}} {{args}}
