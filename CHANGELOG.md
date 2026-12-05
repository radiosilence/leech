# Changelog

## Unreleased

### Added

- **Completion and listing.** Shells set up with `COMPLETE=<shell> leech` complete local paths, `~/.ssh/config` hosts and paths on hosts; `leech ls` lists a directory here or on a host.
- **leech.** Copies files and directories between machines over BitTorrent, with SSH used only to start the far end and agree on what to send. Several connections carry each transfer, a stalled one is dropped and reopened, and an interrupted transfer resumes from the pieces already verified.
- **Rate limit.** `--limit RATE` (`2M`, `500k`, `20mbit`) holds a copy, share or fetch to a rate, sent and received together, for shared links.
- **Progress and JSON output.** Redrawn progress lines on a terminal, plain lines otherwise, and `--json` for one event per line on stdout.
- **Public torrents.** `leech share` hashes a file or directory into an ordinary torrent, prints its magnet link and seeds it on the DHT; `leech get` fetches a magnet link, info hash or .torrent file, resuming and checking against what is already there like a copy, and `--seed` keeps sharing it.
- **Release binaries.** Each release publishes static Linux and macOS binaries for x86-64 and ARM64 (and Windows when it builds), installable with `mise use -g github:radiosilence/leech`; `just release` opens the release pull request.
- **Retries and resume.** A dropped SSH connection, or a transfer that moves no data for `--stall` seconds, is started again up to `--retries` times, resuming from verified pieces; files are written beside their destinations and renamed into place when complete.
- **Nothing to install on hosts.** A host without a matching leech is sent one over the SSH connection, gzipped: the running binary when the host can run it, otherwise the release binary for the host's system, downloaded locally and cached so the host needs no internet access. A glibc build sends the static release binary to Linux hosts. The host keeps only the current version in `~/.cache/leech/bin`, and `--no-keep` leaves nothing behind.
- **rsync-style copies.** `leech SRC DST` copies a file or directory to or from a host with rsync's trailing-slash rules, `--delete`, `--exclude`, `--dry-run` and `--checksum`. Unchanged files are skipped by size and modification time, and a changed file sends only the pieces that differ from the old version.
- **SSH fallback.** When the host's data port cannot be reached directly, data connections run through SSH (`ssh -W`); `--tunnel` asks for that from the start and `--proxy` routes them through a SOCKS5 or HTTP proxy instead.

### Changed

- **Faster fallback to SSH.** When the host's data port does not answer within 250 ms, the SSH route is tried alongside it and whichever connects first is used, instead of waiting up to five seconds; a host reached through SSH is remembered for a day, so later transfers go straight there.
- **Smaller binary.** Release builds use full link-time optimisation: the static Linux binary is about 9.5 MB, 4 MB gzipped, as it is sent to a host.
