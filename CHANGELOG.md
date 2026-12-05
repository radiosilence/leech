# Changelog

## Unreleased

### Added

- **leech.** Copies files and directories between machines over BitTorrent, with SSH used only to start the far end and agree on what to send. Several connections carry each transfer, a stalled one is dropped and reopened, and an interrupted transfer resumes from the pieces already verified.
