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

## Copying

A location is a local path or `host:path`, as with rsync, where `host` is anything `ssh` accepts (`user@host`, an alias from `~/.ssh/config`, `[::1]`). A relative remote path is relative to the remote home directory.

- A source directory with a trailing slash has its contents copied into the destination; without one, the directory itself is copied into it.
- A source file is copied into a destination directory, or becomes the destination path.
- A file is unchanged, and skipped, when it has the same size and modification time (to the second) on both sides. `-c`/`--checksum` compares contents instead; only pieces that differ are sent.
- When a destination file exists but differs, the receiver keeps the pieces of the old version that still match, so a small change to a big file sends little.
- Modification times, permission bits and symlinks are kept. Ownership is not.
- `--delete` removes destination entries the source lacks. Nothing is deleted if part of the source could not be listed.
- `--exclude PATTERN` works as in rsync: `*.tmp` matches a name at any depth, `/build` only at the top, `docs/*.pdf` a path at any depth, and `cache/` only directories. Excluded destination entries are not deleted.
- `-n`/`--dry-run` lists what would be sent, created and deleted.

`-a`, `-r` and `-z` are accepted and ignored, for habit's sake.

Exit status is 0 when everything was copied, 23 when some files were not (as rsync), 20 when interrupted, and 1 on an error.

## Bad links

- Each file is written to `.name.leech.part` beside its destination and renamed into place once all its pieces are verified, so a destination file is never half-written.
- When the SSH connection drops, or no data moves for `--stall` seconds (120), the attempt is started again, up to `--retries` times (5), with a growing wait. Finished files are then unchanged, and part files are checked and resumed. Running the same command again after an interruption does the same.
- A piece that fails verification three times, or that the sender can no longer read, fails the files it holds rather than the whole transfer: the source is most likely changing under it.

## Networking

The host always listens and the machine running `leech` always connects, so only the host needs a reachable port (`--port` fixes it; any free port otherwise). leech first checks that the port can be reached at the address SSH connects to (`--connect ADDRESS` overrides it). If it cannot within three seconds, each data connection runs through SSH instead (`ssh -W`), which also happens with `--tunnel`. A host reached through SSH is remembered for a day, so later transfers skip the check; `--connect` and `--proxy` always try the route they name. A transfer that gets no data at all within 30 seconds over the direct path switches to SSH on its next attempt.

`--proxy socks5://host:port` or `http://host:port` (or `LEECH_PROXY`) makes the data connections through a proxy. Host names are passed to the proxy unresolved, so a rule-based proxy such as sbr can route by domain.

`--limit RATE` holds the data, both directions together, to a rate: `2M`, `500k` or `2MBps` in bytes a second, or `20mbit` or `20Mb` in bits (a capital `B` is bytes, a small `b` bits), to leave room for others on a shared link. Received data is held back by reading the connections more slowly, so TCP slows the sender rather than data being thrown away. `share` and `get` take it too.

`-e`/`--rsh` (or `LEECH_RSH`) sets the remote shell, with its options: `-e 'ssh -p 2222'`.

## Output

On a terminal, progress is a few lines redrawn in place: hashing, checking what the receiver already has, then copying with its rate, time left and connections. `-v` lists each file as it completes; `-q` prints only errors. Sizes are decimal (1 MB = 1000 kB).

`--json` prints one JSON object per line on stdout instead: phases, the plan, progress events from either side, and a final `{"type":"done",…}` or `{"type":"error",…}`.

## Public torrents

```sh
leech share ~/photos                     # print a magnet link, then seed until ctrl-c
leech get 'magnet:?xt=urn:btih:…' ~/in    # fetch it (or an info hash, or a .torrent file)
```

`share` hashes a file or directory into an ordinary torrent that any BitTorrent client can fetch, prints its magnet link on stdout and seeds it, announcing it on the DHT. `--addr HOST` puts this machine's address in the magnet link, so it works without the DHT (on a LAN, say), and `--torrent FILE` writes a .torrent file as well. `--exclude` works as for copies.

`get` finds peers through the DHT, the magnet link's addresses and `--peer HOST:PORT`, fetches the torrent's contents from them, and fetches the data rarest piece first while sharing what it has. Files go through part files and are checked against what is already there, as with copies, so running `get` again resumes. `--seed` keeps sharing once it is complete. With `--proxy`, peer connections go through the proxy and nothing listens for incoming ones; the DHT's UDP traffic does not go through it, so add `--no-dht` to keep everything on the proxy.

A torrent holds files and their modification times and executable bits. It cannot hold symlinks, empty directories or other permission bits, so `share` leaves symlinks out and `get` gives files the permissions the umask allows. Paths in a fetched torrent are checked so that none can reach outside the destination.

`--port` fixes the port peers connect to; `--no-dht` leaves the DHT out. Peers behind NAT reach a sharing machine only if its port is forwarded.

## Other commands

```sh
leech ls box:backup      # list a directory, here or on a host
```

## Completion

leech completes its own arguments, including paths on hosts (listed over SSH with `ls`, so leech need not be installed there) and host aliases from `~/.ssh/config`:

```sh
source <(COMPLETE=bash leech)      # bash; or zsh
COMPLETE=fish leech | source       # fish
```

## How it works

1. Both sides are opened: a worker in this process for a local path, `ssh host sh` running a one-line script that starts `leech serve --stdio` for a remote one. The two then exchange JSON lines.
2. Both trees are listed in parallel and the plan is made here: what to send, which directories, symlinks and empty files to create, what to delete.
3. The sender hashes the files to send into a private torrent, in parallel and remembering piece hashes of unchanged files in `~/.cache/leech/pieces` for next time. The torrent carries a random nonce, so its info hash cannot be guessed.
4. The receiver checks what it already holds (part files and old versions), then the two connect and the receiver fetches the remaining pieces in order, renaming each file into place as it completes.
5. Directory metadata and deletions are applied last.

## Layout

| crate | what |
|---|---|
| `leech-torrent` | bencode, info dictionaries, magnet links, parallel piece hashing |
| `leech-backend` | the `Backend` trait (where files live) and the local file system |
| `leech-engine` | the BitTorrent engine: peer wire, piece picker, transports, pinned TLS, DHT |
| `leech` | the binary: sync planning, the SSH bootstrap and control protocol, progress output, completions |

## Licence

MIT
