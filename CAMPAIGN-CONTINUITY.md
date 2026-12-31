# Campaign: Metadata Continuity

Status: planning and foundation started December 31, 2026. The February 8,
2026 snapshot remains the immutable historical base while the completeness
crawl finishes. This campaign turns Swarmholler into an independently
maintained, continuously updated offline bibliographic catalog instead of a
frozen replica of one snapshot.

Companions: [Metadata Completeness](CAMPAIGN-METADATA.md) owns lossless
acquisition of the pinned base. [Density](CAMPAIGN.md) owns the shared
storage and qualification rules. Neither existing campaign is reopened by
this work.

## Mission

Preserve the February 2026 catalog as immutable provenance, then add newer
records, identifier claims, fields and corrections from independently
maintained sources through append-only overlays. Reconcile before storing:
the target is a living catalog whose facts and source provenance are exact,
not hundreds of millions of duplicated rows.

The objective is achievable without a future Anna's Archive snapshot. The
existing snapshot remains valuable as the historical foundation, especially
for coverage whose contemporary bulk equivalent is unavailable or
restricted. Its integrity is never traded for freshness.

## Non-negotiable invariants

- **Immutable base.** Installed `metadata-full` segments are never rewritten
  or deleted in place. Every base result keeps its snapshot, collection,
  shard and source-line identity. An overlay may add claims or revisions; it
  does not erase the historical fact.
- **Provenance for every fact.** Every source record carries source name,
  snapshot/revision identity, source record ID and a pinned qualification
  receipt. Corrections and enrichments retain both the base fact and the
  superseding source fact.
- **Reconcile before append.** New records, enrichments, corrections,
  duplicates and ambiguous matches are distinct outcomes. A duplicate adds
  no display payload. An ambiguous candidate is quarantined, never
  destructively merged.
- **Exactness and semantics.** Preserve complete core field variants,
  null/empty/missing distinctions, namespaced identifier claims, Unicode and
  all search postings. No lossy hash identity, silent field deletion or
  merge of distinct editions. Search ranking changes require the existing
  recall/nDCG and ordered-result qualification.
- **Disk admission.** Overlay builds follow the same reserve, scratch,
  staging and atomic-publication discipline as the base crawl. No speculative
  bulk transfer starts before rights, source stability, overlap, storage and
  migration budgets are measured.
- **Idempotent continuity.** A rerun of the same source snapshot produces
  the same ledger outcome. Applying the same delta twice is a no-op;
  interrupted publication leaves the previous catalog readable.

## Candidate source priorities

All entries below are candidates until their terms, snapshot stability,
field mapping and overlap are verified and pinned locally. No bulk download
for this campaign has been initiated.

| Priority | Source | Role | Update mechanism | First qualification step |
|---|---|---|---|---|
| P0 | [Open Library](https://openlibrary.org/developers/dumps) | Books, editions, authors | Monthly dumps | Verify dump schema/licence, map edition IDs and ISBN claims, sample overlap by edition |
| P0 | [Crossref](https://www.crossref.org/services/metadata-retrieval/public-data-file/) | DOI scholarly records | Annual public dump plus API deltas | Verify public-file terms, date-filtered delta semantics, deletion/correction handling |
| P0 | [OpenAlex](https://help.openalex.org/access/snapshot/) | Global scholarly works and identifiers | Free quarterly snapshots | Compare work IDs, DOI/PMID aliases and OA fields against base and existing resolver |
| P0 | [DBLP](https://dblp.org/xml/) | Computer science publications | XML dumps | Verify XML schema/licence, venue and author identity mapping, DOI/DBLP key overlap |
| P0 | [arXiv](https://info.arxiv.org/help/oa/index.html) | Scientific preprints | Daily OAI-PMH | Qualify local October 2026 snapshot as first offline overlap audit input |
| P1 | [PubMed](https://pubmed.ncbi.nlm.nih.gov/download/) | Biomedical literature | Annual baseline plus daily deltas | Verify baseline/delta format, PMID/PMCID/DOI mapping and licence |
| P1 | [DataCite](https://datafiles.datacite.org/) | DOI research artifacts | Annual dump plus API | Verify dump manifest, DOI/ORCID/related-ID fields and terms |
| P2 | [Semantic Scholar](https://api.semanticscholar.org/corpus/) | Scholarly works and citations | Monthly datasets | Verify dataset terms, identifier coverage and citation value beyond OpenAlex/Crossref |
| Later | National libraries: [Library of Congress](https://www.loc.gov/cds/products/marcDist.php), [DNB](https://sparql.dnb.de/), [BnF](https://api.bnf.fr/fr/dumps-de-databnffr), [NDL](https://www.ndl.go.jp/en/dlib/standards/opendataset/), [British National Bibliography](https://www.bl.uk/services/collection-metadata-services) | Older, obscure and non-English books; national bibliographies | Varies; some periodic update files | Survey MARC21/UNIMARC overlap and build one shared adapter after P0 sources are stable |

WorldCat/OCLC, Google Books and commercial ISBN datasets are not assumed to
have unrestricted contemporary bulk equivalents. Do not scrape or bypass
access controls; identify lawful APIs/dumps separately if they become
available. The preserved base continues to cover historical OCLC-derived
records meanwhile.

## Architecture

1. **Immutable base.** Compact v3 segments from the February 2026 snapshot
   stay read-only and searchable. Their exact postings and display blocks
   remain authoritative for the historical state.
2. **Streaming source adapters.** Each adapter pins a source snapshot
   manifest, verifies available checksums/counts, streams source records and
   maps them into the common `Record` view (`display`, `search`,
   `identifiers`). Adapters never materialize a full decompressed source.
3. **Candidate lookup.** Exact canonical namespaced identifier claims (DOI,
   ISBN-10/13, ISSN, OCLC, PMID, arXiv, DBLP, OpenAlex and others) select
   candidate base or overlay records. Candidate lookup is not identity by
   itself.
4. **Identity verification and reconciliation.** `continuity.py` currently
   implements the first deterministic policy:
   - no candidate → `new` with full payload;
   - one candidate with no new fields/claims → `duplicate` (no payload);
   - one candidate with only missing/null fields or new identifier claims →
     `enrichment`;
   - conflicting fields with a strong identifier (DOI, ISBN-10/13, PMID,
     DBLP, arXiv, OpenAlex) or corroborating title/author/year evidence →
     `correction` with base/source conflict records and provenance;
   - multiple candidates, or a weak identifier conflict with no corroborating
     identity evidence → `ambiguous` quarantine.
   Policy versions are explicit; adapter field normalization is measured and
   qualified per source because bibliographic matching is not generic
   string equality. Source `null` fields mean no assertion and are omitted
   from patches; explicit empty strings/lists remain values, and base
   null/empty/missing distinctions are preserved.
5. **Append-only overlay.** Qualified deltas publish immutable overlay
   segments with operation kind, source reference, base reference, payload
   patch and conflict list. Deltas never mutate the base. Query readers
   combine base plus overlay with deterministic precedence, exposing
   provenance and supersession while keeping exact identifier/text search
   semantics.
6. **Coverage and update ledger.** A receipt per source snapshot records
   rows read/accepted/new/enriched/corrected/duplicate/ambiguous/quarantined
   plus bytes and schema version. The ledger distinguishes absent coverage
   from a verified negative result and supports source corrections/retractions
   as new versions rather than destructive edits.

Do not choose an overlay codec before the overlap audit measures row shape,
patch sizes, claim density and query fanout. Reuse compact v3 primitives and
its qualification harness where they fit; avoid a second independent
ingestion framework.

## Incremental synchronization and overlap audit

Before importing any source broadly, run a bounded overlap audit against a
representative base sample (and the full base once installed):

1. Pin source snapshot/revision, terms decision, format schema and checksum
   or manifest digest.
2. Normalize a stratified lawful sample into the common `Record` view.
3. Classify every sampled record with the reconciliation policy and report
   counts/bytes for new, enrichment, correction, duplicate and ambiguous,
   plus identifier-scheme and field-level novelty.
4. Measure projected full-source incremental rows/bytes, temporary scratch
   need and query/provenance overhead. Reject or defer sources whose storage
   or reconciliation cost is not justified.
5. Only then request/perform the bounded source transfer with disk admission
   and publish an overlay segment plus receipt.

Priority for the first audit is arXiv because a pinned local importer and
October 2026 snapshot definition already exist (`arxiv_index.py`,
`arxiv_source.json`), followed by Open Library and Crossref/OpenAlex samples.
Initial estimates such as 50M genuinely new records at ~150 B/row (~7 GiB)
are illustrations, not promises; only the audit can settle actual overlap
and density.

## Delivery phases

- **C0 — Foundation (in progress).**
  - [x] Implement deterministic reconciliation kinds, canonical identifier
    matching, source provenance on every outcome, conflict preservation and
    conservative ambiguous quarantine in `continuity.py` with synthetic
    fixture tests in `test_continuity.py`.
  - [x] Record immutable-base/provenance/overlay architecture and source
    priorities in this campaign.
  - [ ] Add a normalized JSONL/source-receipt fixture path and overlap-audit
    runner so one source sample produces machine-readable counts and bytes
    without touching the base.
  - [ ] Verify source terms, update semantics and pinned manifests for the
    first P0 source before any broad transfer.

Current implementation status: `continuity.py` implements only the pure
reconciliation policy and source reference attachment. Snapshot qualification
receipts, normalized feed/overlap runner, idempotent overlay application and
disk admission remain unimplemented prose requirements tracked by the
unchecked C0/C1 items below. Source adapters must merge search-side
`search_doi`/`search_isbn13` claims from `metadata.Core.claims()` into
`Record.identifiers`; otherwise base candidate lookup can miss claims that
exist only in those search fields.
- **C1 — First overlap audit and overlay prototype.**
  - [ ] Audit arXiv October 2026 snapshot against the installed base once
    coverage is sufficiently representative; extend to Open Library and
    Crossref/OpenAlex samples.
  - [ ] Publish an overlay segment format and receipt meeting atomic
    publication, idempotent apply, read-only base and exact provenance.
  - [ ] Prove search parity for base-only queries plus exact provenance for
    enriched/corrected records; quarantine ambiguous candidates from search.
- **C2 — Reusable incremental adapters for P0 sources.**
  - [ ] Implement streaming, resumable adapters for Open Library, Crossref,
    OpenAlex, DBLP and arXiv with source-specific update/delta handling.
  - [ ] Add deterministic reconciliation tests, crash/resume tests and
    ENOSPC/disk-floor qualification for each adapter.
- **C3 — Living-catalog qualification.**
  - [ ] Integrate overlay updates into offline search and inventory with
    coverage, footprint, latency and provenance reporting.
  - [ ] Run full-scale warm/cold search, durability, concurrent-reader and
    rebuild qualification on macOS arm64/APFS and Linux musl.
- **C4 — Expand correction and national-library coverage.**
  - [ ] Add P1 PubMed/DataCite and P2 Semantic Scholar only after measured
    incremental value and lawful access are established.
  - [ ] Build a shared MARC21/UNIMARC adapter for selected national libraries;
    support scheduled weekly/monthly corrections and retractions.

## Qualification and acceptance

A continuity source or overlay is adopted only when:

- its terms and redistribution/processing basis are documented, and the
  pinned snapshot manifest verifies;
- complete core decode, identifier claims, provenance and null/empty/list
  distinctions round-trip exactly, with ambiguous matches excluded from
  destructive merge and visible for review;
- applying the same snapshot twice is byte-for-byte/idempotently a no-op,
  and interruption or corruption never removes the last readable catalog;
- measured new/enrichment/correction/duplicate/ambiguous counts and allocated
  bytes are recorded, with peak temporary disk admitted before work;
- offline identifier/title/author queries preserve exact results/pagination
  and meet the existing search latency/RSS objectives with all installed
  sources;
- coverage accounting distinguishes base-only, overlay-added, corrected and
  unavailable sources rather than silently dropping or overwriting facts.

The long-term goal is a living, offline bibliographic search engine whose
coverage can exceed the February 2026 snapshot while preserving it as the
immutable historical foundation.
