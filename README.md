# leech

Copies files between machines the way `rsync` does, but moves the data as a private BitTorrent transfer over several TCP connections. SSH only starts `leech serve` on the far end and carries a short control exchange. The same engine shares and fetches public torrents, with the DHT and magnet links.

```sh
leech photos/ box:backup/photos      # push the contents of photos/
leech box:/var/log/app ./logs        # pull the directory itself into ./logs
leech -n --delete src/ box:dst/      # show what would change, deleting extras
```

## Why

rsync sends everything down one SSH connection. On a lossy or congested link one stalled TCP stream stalls the transfer, SSH's single-threaded cipher caps the rate, and an interrupted copy starts the file again. BitTorrent already solves these: data is cut into hashed pieces, any piece can arrive over any connection, and a piece is either verified or fetched again. leech opens several connections to the one peer (`--connections`, 4 by default), drops a connection that stops delivering and reopens it, and resumes from the pieces already verified.

SSH is used only where it is good: authenticating and starting the far end. The data is wrapped in TLS 1.3 with certificates pinned over the SSH channel, so neither end trusts anything else; `--no-tls` turns that off when the path already encrypts (an sbr proxy, a VPN). Pieces are checked against their SHA-1 hashes either way.

## Install

```sh
mise use -g github:radiosilence/leech
```

Release binaries are built for Linux (static, so they run on any distribution) and macOS, on x86-64 and ARM64, with a best-effort Windows build. From source: `cargo install --locked --git https://github.com/radiosilence/leech leech`.

Only the machine running `leech` needs it. Nothing is built on a host: one without a leech that speaks the same protocol is sent a ready-made binary over the SSH connection, gzipped when the host has gzip. That is this binary when the host has the same operating system and architecture (and this one is static), otherwise the release binary for the host, downloaded here once and kept in `~/.cache/leech/bin`, so the host needs no internet access. The host keeps that one copy in its `~/.cache/leech/bin` for next time, older versions removed; `--no-keep` runs it from a temporary file deleted when the transfer ends instead, and `--remote-leech PATH` uses a leech already there.

### Shell completion

leech completes its own arguments, host aliases from `~/.ssh/config`, and paths on hosts (listed over SSH with `ls`, so leech need not be installed there). Add one line to the shell's startup file:

```sh
source <(leech completions zsh)     # ~/.zshrc, after compinit
source <(leech completions bash)    # ~/.bashrc
leech completions fish | source     # ~/.config/fish/config.fish
```

The code printed is a small stub that asks `leech`, found on `PATH`, for candidates at each press of tab, so it never goes out of date. It can also be saved as a completion file instead of run at every start: `leech completions zsh > ~/.config/zsh/completions/_leech`, in a directory on `fpath`, completes from the first tab. `COMPLETE=zsh leech` prints the same stub. Completing a path on a host makes an SSH connection each time; with `ControlMaster` set up in `~/.ssh/config` that is quick.

## Quickstart

Copy a directory to a host. The host needs SSH and nothing else: leech installs itself there the first time.

```sh
leech ~/photos box:backup/                # creates backup/photos on box
leech ~/photos/ box:backup/photos/        # the same: contents into that directory
```

Run it again and only what changed is sent. Interrupt it (ctrl-c, a dropped connection) and the same command resumes from the pieces already verified.

Mirror, removing files the source no longer has, after looking first:

```sh
leech -n --delete ~/photos/ box:backup/photos/   # list what would change
leech --delete ~/photos/ box:backup/photos/
```

Keep a host's copy following a directory while you work on it, deletions included, until ctrl-c:

```sh
leech -w --delete ~/project/ box:project/
```

Pull from a host, between two directories here, or a single file:

```sh
leech box:/var/log/app ./logs             # creates ./logs/app
leech ~/src/project/ /Volumes/backup/project/
leech box:big.iso ~/Downloads/
```

On a shared link, hold it to a rate; through a proxy, or when the host's port is blocked:

```sh
leech --limit 2M ~/photos box:backup/     # 2 MB/s; 20mbit for bits
leech --proxy socks5://127.0.0.1:1080 ~/photos box:backup/
leech --tunnel ~/photos box:backup/       # carry the data over SSH
```

Share something as a public torrent, and fetch it elsewhere:

```sh
leech share ~/album                       # prints a magnet link, seeds until ctrl-c
leech get 'magnet:?xt=urn:btih:…' ~/in
```

## Copying

A location is a local path or `host:path`, as with rsync, where `host` is anything `ssh` accepts (`user@host`, an alias from `~/.ssh/config`, `[::1]`). A relative remote path is relative to the remote home directory.

- A source directory with a trailing slash has its contents copied into the destination; without one, the directory itself is copied into it.
- A source file is copied into a destination directory, or becomes the destination path.
- A file is unchanged, and skipped, when it has the same size and modification time (to the second) on both sides. `-c`/`--checksum` compares contents instead; only pieces that differ are sent.
- When a destination file exists but differs, the receiver keeps the pieces of the old version that still match, so a small change to a big file sends little.
- Modification times, permission bits and symlinks are kept. Ownership is not.
- `--delete` removes destination entries the source lacks. Nothing is deleted if part of the source could not be listed.
- `--exclude PATTERN` works as in rsync: `*.tmp` matches a name at any depth, `/build` only at the top, `docs/*.pdf` a path at any depth, and `cache/` only directories. Excluded destination entries are not deleted.
- `--pick PATTERN` narrows the source to the files matching any pattern, read as `--exclude` reads them; a pattern matching a directory takes everything below it. On a terminal the matches are listed with their sizes, all ticked: untick what is not wanted (space, or `a` for all) and confirm with enter, or cancel with `q` to copy nothing. Elsewhere, and with `--json` or `--quiet`, every match is taken, so it works in scripts. No match is an error. With `--delete`, only destination files matching the pick and not unticked are deleted, one by one; whatever lies outside the pick is left alone. Directories are not deleted, even when emptied, because entries left out by `--exclude` may still be in them. The choice is made once: when a copy is started again after a lost connection, or repeated by `--watch`, unticked files stay out and new matches are taken without asking.
- `--pick` without a pattern lists every file of the source, none ticked, to tick what is wanted. It needs a terminal. Put it last, after the paths: clap would otherwise take the source for a pattern. As nothing matches, files that turn up later in a `--watch` are not taken.
- `-n`/`--dry-run` lists what would be sent, created and deleted.
- `-w`/`--watch` keeps watching the source after copying it and copies again whenever something in it changes, until interrupted; with `--delete`, removals are carried over too. Changes within 300 ms of each other are taken together, and changes to excluded paths are ignored. The source's own end watches it: this process for a local source, the host session for one on a host. The connections to a host stay open between copies, so a copy after a change starts at once rather than with a new SSH connection. After a dropped connection to a source's host is made again, a copy runs at once, since what changed meanwhile cannot be known here; unchanged files are skipped, so it is cheap. A copy that fails is reported and the watch carries on; when the host cannot be reached at all (restarting, say, with `--retries` used up), the watch tries again after a wait that grows to a minute, for as long as it is left running. A signal, a cancelled `--pick` or another run taking the session over ends it, as does an error that can never recover: a missing source, two remote locations, or a host that refuses this end for good (an unknown name, a rejected key, a leech that cannot be installed). Where the platform's watcher cannot cover the tree (Linux's limit on inotify watches, a file system without change notification, or the watcher failing; an error about one path only counts as a change), the source is rescanned every 10 seconds instead and a warning says so once. ctrl-c, SIGTERM and SIGHUP end the host session as well.

`-a`, `-r` and `-z` are accepted and ignored, for habit's sake.

Exit status is 0 when everything was copied, 23 when some files were not (as rsync), 20 when interrupted, and 1 on an error.

## Bad links

leech behaves like a BitTorrent client: once a transfer has started, either end, or both, can lose the network, sleep, or move to another network entirely, and the transfer carries on when they can reach each other again, with nothing on either side starting over.

- On the host, the transfer runs in a session process detached from SSH (its socket is in `~/.cache/leech/sessions`, or a private `/tmp/leech-UID` where that path would be too long for a socket). SSH only carries its control channel, through a small relay. When SSH drops, the session keeps its transfer and its listening port, and waits up to a day for this end to come back before stopping.
- This end reconnects SSH in the background, for as long as it is left running, and picks the session up again; requests that were waiting for an answer get it. Both ends send a heartbeat on the control channel, so an SSH that is stuck rather than closed (blocked on a prompt, say, or suspended) is noticed after 90 seconds without a word from the host, killed and replaced. An attempt to reconnect that has not reached the host in the same time, such as one stuck on a name lookup, is killed and made again. Data connections are reopened separately as soon as the two ends can reach each other, resolving the host's name again each time, so a host whose address changed is found again (over Tailscale, by its MagicDNS name).
- Each data connection tries the direct path first and SSH (`ssh -W`) when that does not get through within a few seconds, so a host that moves behind a NAT, or loses its open port, is still reached.
- A transfer that moves no data for `--stall` seconds (120) is reported and waited out, not abandoned.
- If the host session is gone (the host restarted, or nobody came back within a day), the copy starts again: finished files are then unchanged, and part files are checked and resumed. Running the same command again after an interruption does the same. `--retries N` gives up after N such starts in a row that moved no data, for scripts that must finish; by default there is no limit. Errors that another attempt cannot fix, such as an unknown host, refused authentication or a missing source, end the copy at once.
- Each file is written to `.name.leech.part` beside its destination and renamed into place once all its pieces are verified, so a destination file is never half-written.
- A session ends as soon as the copy does. One left waiting by a run that was interrupted (ctrl-c, a crash) is ended when the same command is run again on the same machine, in either direction, and also by any run that copies into the same destination on the host, so two never write the same part files. A run whose session was ended that way while it was still going stops with an error rather than starting again, so two runs of the same copy do not take turns. SIGTERM and SIGHUP stop this end as ctrl-c does, ending its SSH connections. A session stopped by SIGTERM, SIGHUP or SIGINT removes its files; the files of one killed outright are removed by the next session started on that host. A binary sent with `--no-keep` deletes itself as soon as it starts, so nothing is left behind however the run ends.
- A piece that fails verification three times, or that the sender can no longer read, fails the files it holds rather than the whole transfer: the source is most likely changing under it.

## Networking

The host always listens and the machine running `leech` always connects, so only the host needs a reachable port (`--port` fixes it; any free port otherwise). leech first checks that the port can be reached at the address SSH connects to (`--connect ADDRESS` overrides it). If it cannot within three seconds, each data connection runs through SSH instead (`ssh -W`), which also happens with `--tunnel`; if it can, each connection still falls back to SSH by itself when the direct path later stops working. A host reached through SSH is remembered for a day, so later transfers skip the check; `--connect` and `--proxy` always try the route they name. A transfer that gets no data at all within 30 seconds over the direct path switches to SSH on its next attempt.

`--proxy socks5://host:port` or `http://host:port` (or `LEECH_PROXY`) makes the data connections through a proxy. Host names are passed to the proxy unresolved, so a rule-based proxy such as sbr can route by domain.

`--limit RATE` holds the data, both directions together, to a rate: `2M`, `500k` or `2MBps` in bytes a second, or `20mbit` or `20Mb` in bits (a capital `B` is bytes, a small `b` bits), to leave room for others on a shared link. Received data is held back by reading the connections more slowly, so TCP slows the sender rather than data being thrown away. `share` and `get` take it too.

`-e`/`--rsh` (or `LEECH_RSH`) sets the remote shell, with its options: `-e 'ssh -p 2222'`.

## Output

On a terminal, progress is a few lines redrawn in place: hashing, checking what the receiver already has, then copying with its rate, time left and connections. Hashing and checking also show their rate and time left once they have run for a second, measured over the last ten seconds; both are usually bound by how fast the disk reads, so a faster hash would not shorten them. The totals are those of the whole copy; while a batch is sent, the hashing of the next is shown beside it. Below the totals, as a torrent client would, come the files in progress (bytes verified of each, and its rate) and the data connections (address, route, TLS, rates, and whether each is receiving, sending, choked, waiting or queued for an upload slot). Only the busiest four of each are listed, followed by a count of the rest, so however many files or connections there are the view grows by at most ten lines. A file's progress counts the bytes received of pieces still in progress, so a file smaller than a piece shows as it arrives rather than all at once. Each end shows its own connections: a push lists those of the local sender, a pull, `share` and `get` those of the local engine. When they all go to one host, only the port is shown. `-v` lists each file as it completes; `-q` prints only errors. Sizes are decimal (1 MB = 1000 kB).

When stderr is not a terminal, progress is one plain line every ten seconds, naming the busiest file.

`--json` prints one JSON object per line on stdout instead: phases, the plan, progress events from either side, and a final `{"type":"done",…}` or `{"type":"error",…}`. Progress events carry the files in progress (`active`, busiest first, with `files_active` counting them all) and the connections (`peers`), so scripts see what the terminal view shows. A copy sent in more than one batch reports `{"type":"batch","batch":…,"batches":…,"files":…,"bytes":…}` as each batch starts (counted from 0); its `hashing` and `progress` events then count the whole copy (`total`, `verified`, `files_total`, `files_done`, `downloaded`), carrying the `batch` they came from, while the rate, files in progress and connections are those of the batch being sent.

## Public torrents

```sh
leech share ~/photos                     # print a magnet link, then seed until ctrl-c
leech get 'magnet:?xt=urn:btih:…' ~/in    # fetch it (or an info hash, or a .torrent file)
```

`share` hashes a file or directory into an ordinary torrent that any BitTorrent client can fetch, prints its magnet link on stdout and seeds it, announcing it on the DHT. `--addr HOST` puts this machine's address in the magnet link, so it works without the DHT (on a LAN, say), and `--torrent FILE` writes a .torrent file as well. `--exclude` works as for copies. Copies and shares always leave out leech's part files and the `.NAME.INFOHASH.leech-pick` and `.NAME.INFOHASH.leech-edges` files a picked `get` keeps.

`get` finds peers through the DHT, the magnet link's addresses and `--peer HOST:PORT`, fetches the torrent's contents from them, and fetches the data rarest piece first while sharing what it has. Files go through part files and are checked against what is already there, as with copies, so running `get` again resumes. `--pick PATTERN` fetches only the matching files, and a bare `--pick` lists them all to choose from, as for copies, with patterns matched below the torrent's top directory; only the pieces holding them are fetched. A piece shared with a file left out is fetched whole, unless the bytes already where that file would go make it whole. That file's bytes in it are kept in one edge store per torrent, `.NAME.INFOHASH.leech-edges` beside the torrent's directory, until the fetch completes; files left out get no part files or directories, and part files already there are left alone. A `.NAME.INFOHASH.leech-pick` file then records those pieces, so a later `get` finds the picked files complete without fetching them again. With `--seed`, only pieces lying wholly in fetched files are shared. `--seed` keeps sharing once it is complete. With `--proxy`, peer connections go through the proxy and nothing listens for incoming ones; the DHT's UDP traffic does not go through it, so add `--no-dht` to keep everything on the proxy.

A torrent holds files and their modification times and executable bits. It cannot hold symlinks, empty directories or other permission bits, so `share` leaves symlinks out and `get` gives files the permissions the umask allows. Paths in a fetched torrent are checked so that none can reach outside the destination.

`--port` fixes the port peers connect to; `--no-dht` leaves the DHT out. Peers behind NAT reach a sharing machine only if its port is forwarded.

## Other commands

```sh
leech ls box:backup      # list a directory, here or on a host
```

## Measured speed

1 GB of random data between two Linux hosts joined by Tailscale on a direct path (16 ms round trip), one connection (`leech share` on one host, `leech get --peer` on the other, no TLS), with runs of each kind interleaved:

| Transfer | Time |
| --- | --- |
| Plain TCP, one stream (`nc`) | 9.6 to 10.1 s (about 100 MB/s) |
| leech 0.0.7 | 10.2 s |
| leech 0.0.8 | 10.0 to 10.1 s |

A later session on the same path, comparing 0.0.8 with the request queue sizing described below (0.0.9), interleaved:

| Transfer | Time |
| --- | --- |
| Plain TCP, one stream (`nc`) | 11.1 s |
| leech 0.0.8 | 10.0 to 11.3 s |
| leech 0.0.9 | 9.7 to 10.1 s |

leech fills this link with a single connection. An earlier run on the same path took 18.6 s; it could not be reproduced and was most likely the link at the time, which is why a measurement here is always set against plain TCP on the same path in the same session.

A connection keeps at least three seconds of its smoothed rate in requests (at least 64), as earlier versions did. That rate takes a second to time, so from its first round trip a connection also measures its delivery rate and shortest round trip, and keeps four times their product plus 16 requests when that is more. The queue therefore grows each round trip from the start of a connection rather than waiting for the first rate estimate, and covers round trips too long for three seconds of rate. Through a relay adding 50 ms each way, a connection carries 37 MB in its first second, against 8 MB before.

## How it works

1. Both sides are opened: a worker in this process for a local path, `ssh host sh` running a one-line script that starts a host session (`leech serve --stdio --session ID`) for a remote one, detached from SSH, and relays to it. The two then exchange JSON lines.
2. Both trees are listed in parallel and the plan is made here: what to send, which directories, symlinks and empty files to create, what to delete.
3. The files to send are split into batches, each its own private torrent: the first of 256 MiB, each after it twice the last, up to 8 GiB. The sender hashes a batch in parallel, remembering piece hashes of unchanged files in `~/.cache/leech/pieces` for next time. Each torrent carries a random nonce, so its info hash cannot be guessed.
4. The receiver checks what it already holds of the batch (part files and old versions), then the two connect and the receiver fetches the remaining pieces in order, renaming each file into place as it completes. Meanwhile the sender hashes the next batch, so data moves within seconds of the scan, and a copy from a slow disk takes about as long as reading it once to hash rather than that plus sending. Batches grow so that the second or two each takes to start stays small beside sending it, and stay small enough that the second read, to send, is likely to come from the page cache. An interrupted copy started again finds the earlier batches' files unchanged and resumes the rest.
5. Directory metadata and deletions are applied last, once every batch is in.

## Layout

| crate | what |
|---|---|
| `leech-torrent` | bencode, info dictionaries, magnet links, parallel piece hashing |
| `leech-backend` | the `Backend` trait (where files live) and the local file system |
| `leech-engine` | the BitTorrent engine: peer wire, piece picker, transports, pinned TLS, DHT |
| `leech` | the binary: sync planning, the SSH bootstrap and control protocol, progress output, completions |

## Licence

MIT
