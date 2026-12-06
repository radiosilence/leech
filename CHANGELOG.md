# Changelog

## 0.2.0

### Changed

- **leech is now muzamana, and the command is `mza`.** The crates are `muzamana`, `muzamana-engine`, `muzamana-backend` and `muzamana-torrent`; the repository moves to `radiosilence/muzamana`. Environment variables start `MZA_` instead of `LEECH_`, `--remote-leech` is `--remote-mza`, part files end `.mza.part` and a picked `get` keeps `.mza-pick` and `.mza-edges` files, and the hash cache is `~/.cache/mza` (an existing `~/.cache/leech` is moved there on first use, so nothing is hashed again). A transfer left half-done under `leech` is not resumed by `mza`, and hosts are given the matching `mza` as with any version change.

### Internal

- **The README names the completion file `_mza`.** It still said `_leech`, which zsh would not load for the renamed command.
- **The README and crate description open with what the design is for.** Resilience over poor connections, which the rest of the README already explained, is now the first thing said.

## 0.1.1

### Fixed

- **A bare `--pick` without a terminal is refused at once.** It failed only after connecting, and under `--watch` repeated the error on every change.
- **The hashing time left counts only bytes read.** Pieces found in the hash cache arrive almost at once and made the estimate far too short.

## 0.1.0

### Added

- **`--watch` takes a source on a host.** The host session watches the source and this end copies after each settled change, as a local watch does. Every watch keeps its connections to a host open between copies rather than starting SSH and a host session for each, copies again at once after a dropped connection is made again, and ends the host session when interrupted. A tree the platform's watcher cannot cover, such as one past Linux's inotify watch limit, is rescanned every 10 seconds instead, with a warning. The protocol is now `leech/5`; hosts get the matching binary on the next run.
- **A bare `--pick` lists every file to choose from.** Without a pattern, the checklist offers the whole source (or torrent) with nothing ticked. It needs a terminal and goes after the paths, since a value straight after `--pick` is read as its pattern.
- **Hashing and checking show a rate and time left.** Long runs of either no longer give only bytes done; the estimate uses the last ten seconds.

### Fixed

- **`--pick` ends when its terminal goes away.** A checklist whose terminal hung up, such as a closed window or a dropped ssh session, kept a core busy and ignored SIGTERM, because the terminal library retries a failing read for ever. The checklist now notices the hangup and cancels the copy.
- **Completion continues past a name with spaces.** zsh and bash hand a completer the word as typed, so after completing `Person of Interest/` the next Tab asked for `Person\ of\ Interest/` literally and found nothing. The word's quoting is now removed first, including a quote still open.

## 0.0.9

### Changed

- **A connection's request queue grows from its first round trip.** Each connection measures its delivery rate and shortest round trip, and keeps four times their product plus 16 requests outstanding when that is more than the three seconds of smoothed rate (at least 64 requests) it already kept. That sizing waits for a one-second rate sample, which held the first second of a transfer to 64 requests, or 1 MiB per round trip; the queue never falls below it.

### Internal

- **The README's measured speed is corrected.** Repeated, interleaved runs show one connection filling a 100 MB/s path with a 16 ms round trip, as plain TCP does; the earlier figure of about half was a single run that could not be reproduced.

## 0.0.8

### Added

- **Files in progress and connections in the progress view.** Below the totals, a copy, `share` or `get` lists the busiest files being received (bytes verified, rate) and the busiest data connections (address, route, TLS, rates, and whether each is receiving, sending, choked, waiting or queued), four of each at most, with a count of the rest. `--json` progress events carry the same data as `active`, `files_active` and `peers`.
- **`--pick PATTERN` copies or fetches only the files matching it.** Patterns are read as `--exclude` reads them, for copies in either direction and for `get`, which fetches only the chosen files' pieces. On a terminal the matches are listed in a checklist to untick what is not wanted; elsewhere every match is taken. With `--delete`, nothing outside the pick is deleted.

### Fixed

- **A reconnection that hangs is abandoned.** An attempt to reconnect that has not reached the host within 90 seconds is killed and made again. SSH's own timeouts do not cover every stall, such as a name lookup that never returns, and a single stuck attempt used to leave a copy waiting for good.
- **SIGTERM and SIGHUP stop a copy as ctrl-c does.** leech now ends its SSH connections when it is sent SIGTERM or SIGHUP, as by a service manager or a closed terminal. Before, it exited and left them running.

### Internal

- **The README records a measured transfer speed.** One gigabyte between two hosts over Tailscale, set against plain TCP on the same path, so that throughput regressions and improvements have a baseline.

## 0.0.7

### Fixed

- **Running an interrupted pull again ends the session it left.** A run now names itself to the host by a digest of the machine, user and both locations, and the host ends any other session with the same name, whichever way the data goes. Before, only a run receiving on the host replaced its predecessor, so a restarted pull left the old session waiting for a day. A run still going when its session is taken over this way now stops with an error instead of starting again, so the same copy run twice at once no longer has the two take turns.
- **Host sessions clean up after signals.** A session stopped by SIGTERM, SIGHUP or SIGINT removes its socket and log, as one ending normally does, and starting a session removes the files of any that were killed outright.
- **A stuck SSH connection is replaced.** The host now sends heartbeats on the control channel as well, and this end reconnects after 90 seconds without a word from it, rather than waiting on an SSH that neither carries anything nor exits (blocked on a prompt, or suspended). The protocol is now `leech/4`, so hosts are sent the matching binary.

## 0.0.6

### Added

- **Transfers survive both ends losing or changing network.** On a host, a copy now runs in a session detached from SSH, which keeps the transfer going through a dropped connection and waits up to a day for the other end; this end reconnects in the background and picks the session up again, and data connections are reopened as the two ends can reach each other, each trying the direct path and then SSH. Nothing restarts unless the host session is gone, in which case the copy resumes from part files as before. A stalled transfer is waited out rather than abandoned. The control protocol is now `leech/3`, so hosts are sent the matching binary.

### Fixed

- **`--no-keep` leaves nothing behind however a run ends.** The binary sent for one run deletes itself as soon as it starts, rather than when the run ends cleanly.

## 0.0.5

### Added

- **`--watch`.** `-w` keeps watching a local source after copying it and copies again whenever it changes, until interrupted; with `--delete`, removals follow. Bursts of changes are taken together, and changes to excluded paths are ignored.

### Changed

- **Retries until interrupted.** A dropped connection or stall is retried for as long as leech runs, waiting up to 30 seconds between attempts, instead of giving up after five, so a host that is away for days is picked up again when it returns. `--retries N` still caps it, now counting only attempts in a row that moved no data.

## 0.0.4

### Fixed

- **Progress lines no longer pile up when wider than the terminal.** Status lines are clipped at the terminal's edge instead of wrapping, so each redraw replaces the last; before, a line that wrapped left a broken copy of itself behind.
- **`leech completions zsh` works as a completion file.** Saved on `fpath` and autoloaded by the first tab, it completes at once instead of only registering itself for the next tab; sourced, it registers as before.

## 0.0.3

### Added

- **`leech completions SHELL`.** Prints the completion setup for bash, zsh, fish, elvish or PowerShell, the same as `COMPLETE=SHELL leech`; the code calls `leech` through `PATH`, so a saved copy keeps working after an upgrade.

### Changed

- **README.** Install covers shell completion, and a quickstart walks through copying, mirroring, pulling, rate limits, proxies and public torrents.

### Fixed

- **Deletions are reported when nothing else changed.** A `--delete` run that only removed files said "nothing to send" without the count.

## 0.0.2

### Fixed

- **Low rate limits no longer stall connections.** Queued uploads wait for the limit one block at a time instead of stacking up debt that later blocks queued behind for tens of seconds, a connection held back by the limit keeps answering keepalives, cancels and stops, and a block whose peer was choked during the wait is not sent.
- **`--limit` reads bytes and bits by case.** `2MBps` and `2MB` are bytes a second and `10Mb` and `10mbps` are bits, as network speeds are written; previously `2MBps` was read as bits and `10Mb` as bytes.
- **Direct routes are no longer abandoned for SSH on slow links.** A direct data connection is given three seconds before SSH carries the transfer, instead of SSH being declared the winner as soon as `ssh -W` started; `--connect` and `--proxy` are no longer overridden by a host remembered as needing SSH.
- **Remembered hosts survive concurrent runs.** The list of hosts reached through SSH is written to a temporary file and renamed into place.

## 0.0.1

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
