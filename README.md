# Wikimedia edit war radar

![Wikimedia edit war radar: headline result](docs/banner.png)

**Question:** right now, which Wikipedia (and sister project) pages are being fought over, and how
much of the editing is done by bots rather than people?

A small streaming pipeline over the public
[Wikimedia EventStreams](https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service)
feed (`mediawiki.page_change.v1`): a resumable producer, a durable partitioned log with consumer
offsets, event-time windows with late-event handling and replay, and a live Streamlit view.

```mermaid
flowchart LR
    S[Wikimedia EventStreams<br/>server-sent events] --> P[Producer<br/>filter, slim, resume by Last-Event-ID]
    P -->|key = wiki:page_id| L[(Partitioned log<br/>4 JSONL files, fsync)]
    L -->|read from committed offset| C[Processor<br/>dedupe, windows, watermark, reverts]
    C -->|one transaction:<br/>results + offset| D[(SQLite)]
    D --> R[radar report]
    D --> U[Streamlit dashboard]
```

## Run it

Needs [uv](https://docs.astral.sh/uv/). No API key.

```bash
uv sync
export WIKI_RADAR_CONTACT="you@example.com"   # Wikimedia asks clients to identify themselves

# live: three terminals
uv run radar collect                 # producer, Ctrl-C to stop
uv run radar process --follow        # consumer
uv run streamlit run dashboard.py    # http://localhost:8501

# or catch up on history, then analyse it
uv run radar collect --backfill-minutes 360
uv run radar process
uv run radar report
uv run radar replay                  # rebuild all results from the log

uv run pytest                        # offline, on a synthetic fixture
```

## How it works

- **Producer.** Keeps page edits and creations, drops canary events. The stream position is saved
  only *after* the records are fsynced, so a crash can repeat events but not skip them.
- **Log.** One append-only JSON-lines file per partition. All edits of a page share a partition, so
  their order is kept. An offset is a byte position. A half-written last record is ignored by
  readers and truncated when the producer restarts.
- **Processor.** Results and consumer offset commit in the same SQLite transaction, and event ids
  are remembered, so at-least-once delivery gives each event one effect.
- **Windows.** One-minute tumbling windows on the edit's own timestamp (`rev_dt`), per wiki and
  actor type (registered, temporary account, bot). Each partition has a watermark 30 s behind the
  newest timestamp it has seen; an event for an already closed window goes to a `late` table.
- **Edit wars.** MediaWiki marks a revision that reverts earlier ones. For each page, ignoring bot
  reverts and self-reverts, any 60-minute span with 3 or more reverts is flagged:
  - `edit_war` if two editors reverted *each other*;
  - `revert_burst` if the reverts are one-way, which is usually vandalism clean-up.

## Findings

From one run on 31 December 2026: six hours of the stream, 15:25 to 21:25 UTC, 566,981 page edits and
creations. This is one afternoon and
evening on New Year's Eve, not a typical day.

- **Bots made 36% of edits** (203,421 of 566,601 counted in windows), very unevenly: 99.9% on
  Korean Wikisource, 80.5% on Arabic Wikipedia, 51.7% on Commons, 11.9% on English Wikipedia.
- **Temporary (logged-out) accounts revert far more often:** 3.1% of their edits are reverts,
  against 0.9% for registered accounts and 0.5% for bots.
- **English Wikipedia is where the reverting happens:** 1,388 of 4,520 reverts, with about 6% of
  the edits. 14 of the 20 `edit_war` pages are there.
- **20 pages met the `edit_war` rule and 17 the `revert_burst` rule.** The largest had
  16 reverts by 6 editors in 26 minutes, on an English Wikipedia template.
- **Most "edit wars" are not two established editors disagreeing.** In only 8 of the 20 pages was
  there a mutual pair of registered accounts; in the other 12 a temporary account was on one side,
  which often looks like someone repeatedly undoing a patroller's clean-up.
- **The reverted editor was known for only 2,072 of 4,520 reverts**, so `edit_war` is undercounted.
- **The feed is fast, with a long tail:** half of events were published within 1.1 s of the edit and
  99% within 8.1 s. 380 events were late: 303 were more than an hour old when published (the oldest
  revision is dated 2004, consistent with page imports), and 77 were less than ten minutes behind.
- **Replay gave an identical report** from the same log (566,981 records in about 20 s on an Apple Silicon Mac).

## Trade-offs

- **A file log instead of Kafka.** It shows the mechanics (keys, partitions, offsets, replay) in
  about 60 lines with nothing to install. It has no replication, retention, consumer-group
  rebalancing or concurrent writers; with Kafka, `log.py` is the part that would be replaced.
- **SQLite for state.** Committing offsets and results together is what makes restarts safe. It
  also limits the processor to one writer.
- **Per-partition watermarks.** The output is the same for any batch size or partition interleaving,
  so a replay reproduces the live result. The cost: a quiet partition's last windows stay open.
- **Late events** are left out of the window counts but still used for edit-war detection, where
  completeness matters more than a final number per minute.
- **`page_change` instead of `recentchange`.** It carries the revert information and editor flags
  directly, so there is no guessing from edit summaries in hundreds of languages.

## Limitations

- A revert is what MediaWiki detects as one. Partial reverts made by hand are invisible.
- If the reverted edit was made before collection started, its author is unknown, so the page can
  only show as a `revert_burst`.
- A flag is a lead to look at, not a judgement: three reverts can be ordinary maintenance.
- State and the log grow without bound; there is no retention or compaction.
- The dashboard shows windows including the still-open ones, and scans are not tuned for days of data.
- Run only one producer per data directory.

## Data source and licence

Events come from Wikimedia EventStreams, used under the
[Wikimedia Terms of Use](https://foundation.wikimedia.org/wiki/Policy:Terms_of_Use) and the
[User-Agent policy](https://foundation.wikimedia.org/wiki/Policy:Wikimedia_Foundation_User-Agent_Policy).
Text contributed to Wikimedia projects is generally CC BY-SA 4.0 (and GFDL); Wikidata's structured
data is CC0. Events contain public usernames, which stay in the local `data/` directory (ignored by
git); the report and dashboard do not show them.

Code: MIT, see [LICENSE](LICENSE).
