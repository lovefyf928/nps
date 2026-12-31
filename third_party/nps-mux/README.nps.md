# NPS multiplexing transport

This directory contains the transport sources from `ehang.io/nps-mux`
at `v0.0.0-20210407130203-4afa0c10c992` (GPL-3.0, see LICENSE).
The original module checksum is
`h1:LvlcB+8JveSBprHnva0g+OyLwAH8CRxEwtWzTe6ocoE=`.
The upstream traffic-control helpers, sample limiter and external test harness
are not needed by NPS and are omitted.

The import commit preserves the original transport files. Subsequent changes
are maintained locally in this repository to address races during queue
publication and concurrent stream shutdown while retaining the wire format.
Review the local changes against the import commit when updating the module.

## Local changes

On 2026-12-30 the transport was updated for NPS. The priority queue now
publishes frames under a lock, session shutdown wakes blocked work, window
notifications cannot stall other streams, and a single buffered writer
batches frames already queued. The original stream IDs, flags, segment
sizes, payload boundaries and byte order are retained.

Run `go test -race ./...` from this directory. The top-level Go command
skips nested modules. Run the parent project's integration checks against
an unmodified NPS/NPC pair when changing framing or flow control.
