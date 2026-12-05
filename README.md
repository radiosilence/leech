# leech

Copies files between machines the way `rsync` does, but moves the data as a BitTorrent transfer. SSH starts `leech serve` on the far end and carries a short control exchange; everything else goes over its own TCP connections.

Work in progress.

## Why

rsync sends everything down one SSH connection. On a lossy or congested link one stalled TCP stream stalls the transfer, and an interrupted copy has to re-read both sides to find where it got to. BitTorrent already solves both: data is cut into hashed pieces, any piece can arrive over any connection, and a piece is either verified or fetched again. leech opens several connections to the one peer, drops one that stops delivering and reopens it, and resumes from what has already been verified.

SSH is only used where it is good: authenticating and starting the far end. The data does not pay for SSH's encryption a second time when it travels inside a tunnel (such as an sbr proxy) that already encrypts; by default it is wrapped in TLS 1.3 with certificates pinned over the SSH channel, and `--no-tls` turns that off.

## Licence

MIT
