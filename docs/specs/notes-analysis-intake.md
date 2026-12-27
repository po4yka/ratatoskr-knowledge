# Notes analysis intake

How Knowledge analyses the Markdown files of a connected vault. `notes-analysis-intake` in the
`ratatoskr-workspace` specs defines the shared behaviour; this file covers the Knowledge side.

## Analysis request

- `evt.notes.file.changed.v1` of the producer `ratatoskr-notes` is itself the request. No other message asks
  for a note analysis.
- One `file_id` and revision has exactly one run, whatever the number of redeliveries.
- Only a file with the media type `text/markdown` is analysed. Another media type is acknowledged with no
  run and no error, and what was derived from the file earlier is removed.
- A rename keeps the revision and the run. The title in search follows the new file name.

Tests: `services/knowledge/tests/notes_intake.rs`.

## Deletion and disconnection

- A `deleted` change removes the analyses, embeddings and search entries of the file.
- `evt.notes.vault.disconnected.v1` removes them for every file of the connection. After it, no search of the
  owner returns such a file and no embedding of it remains.
- The highest connection sequence of a file wins. An older event that arrives after a deletion or a
  disconnection creates no run and no search entry.
- A changed note that the user [removed from the library](library-removal.md) creates none either, until the user
  brings it back.

Tests: `services/knowledge/tests/notes_intake.rs`.

## Note bytes

- Knowledge reads note bytes only from the notes blob root in `RATATOSKR__BLOBS__NOTES_ROOT`, and never
  writes there. Without the setting no note is read.
- The unit gets read access through `SupplementaryGroups` with the group `ratatoskr-notes-blobs`, and lists
  the root in `ReadOnlyPaths`. The operator example sets
  `RATATOSKR__BLOBS__NOTES_ROOT=/mnt/nvme/ratatoskr/blobs/ratatoskr-notes`.
- A missing blob and a digest or length mismatch are transient: the message is negatively acknowledged with
  the redelivery delay, and no run is created.
- A note above the blob size limit, a note that is not UTF-8 and a note of more than 32000 characters are
  refused for good, and what was derived from earlier revisions of the file is removed.

Tests: `services/knowledge/tests/notes_intake.rs`, `services/knowledge/tests/deployment_profile.rs`.
