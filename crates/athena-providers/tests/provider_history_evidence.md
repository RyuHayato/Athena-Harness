# Prompt 11: offline provider/history evidence

Verified on 2026-11-30 with production `MultiProtocolRouter` routing, the real
three HTTP request adapters, real compaction paths, a JSON conversation
round-trip followed by resume, and loopback HTTP fixtures. No live service or
model was contacted. Fixture signature/encrypted bytes test preservation and
wire placement; they do not prove acceptance of a cryptographic signature by a
live provider.

The shared `fixtures/history.rs` has 63 turns, a pinned instruction, two
two-call assistant transactions, success/error results, thinking plus a
signature, encrypted reasoning, and 54 distinct historical-detail turns.
The resumed transcript has 64 turns. Each projected result is checked against
its native matching call ID and multiplicity. Anthropic error flags, thinking
order/signature, and the native compaction block are checked structurally.
Responses native reasoning and compaction seals are checked structurally.
Project instructions reach the first compaction request and all generations.

## Captured JSON sizes

These are canonical compact JSON byte lengths of parsed captured request
bodies, not token counts, live-provider measurements, or a performance claim.
Request 0 compacts; request 1 generates using the boundary; request 2 resumes;
request 3 switches provider and restores archived history.

| Origin / switch | Compact | Generate | Resume | Foreign restore |
| --- | ---: | ---: | ---: | ---: |
| Responses / Anthropic | 5298 | 1975 | 2087 | 5378 |
| Anthropic / Responses | 3978 | 1843 | 1921 | 7394 |
| Compatible / Responses | 3851 | 1614 | 1695 | 7335 |

The compact request has two native call/result pairs; native generations have
the two recent pairs; foreign restore has all four pairs and all 54 historical
details. Pinned instructions survive generation, resume and restore.

The context test shares the same fixture and uses `apply_compaction` and
`AthenaContextEngine::with_store`: a native boundary projects 62 turns; each
foreign wire projects 65, retaining the archived originals and boundary.
Responses, Anthropic, compatible and CLI context projections are checked.
This is shared-store restoration plus serialized conversation resume, not a
claim that the in-memory context store persists across process restarts.

## Continuation rejection

An explicit 404 `previous_response_not_found` and a later 400
`invalid_previous_response_id` each cause exactly one replay without an anchor.
The second request supplied only a delta: the replay restores locally retained
history and adds that delta. Five captured bodies measure
`[7087, 601, 7199, 571, 7276]` canonical JSON bytes. A repeated rejection is
returned after the second HTTP request. Generic 400, 404 and 503 errors whose
prose mentions the anchor never authorize a replay, and upstream secret-canary
prose never appears in the returned error. No speculative replay follows a
network/transient error or an accepted stream. Local replay history is bounded
by the existing in-memory session map; after process restart the caller still
needs to restore its full transcript.

## Commands and results

```powershell
& 'C:/Users/Ryuzaki/.cargo/bin/cargo.exe' test --locked --offline -p athena-providers -p athena-context --target-dir target/wave3-agent5 --test provider_history -- --nocapture
& 'C:/Users/Ryuzaki/.cargo/bin/cargo.exe' test --locked --offline -p athena-providers -p athena-context --target-dir target/wave3-agent5
```

Focused: context 2 + providers 6 = 8 passed, 0 failed, 0 ignored. Full: context
67 + providers 187 = 254 passed, 0 failed, 0 ignored; both doc-test targets have
0 tests. Evidence output is in `target/wave3-agent5/resume-prompt11-evidence.log`;
the final full run is `target/wave3-agent5/resume-prompt11.log`. Existing prompt
05 schema measurements remain separately recorded in
`schema_request_measurements.md`.
