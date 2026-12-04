# SegmentClaim

Segment claims of one table, which concurrent `RECLUSTER` rounds take on the segments they rewrite. Meta puts the claim with `PutSequential` and a TTL, lists the table's claims, and the claim wins iff no smaller live claim overlaps it; a loser deletes its record, and the winner refreshes the TTL and hands the claim to a `LeaseKeeper`. It asks:

- Can two overlapping claims both be owned on live records?
- Does a lost claim leave a record behind, and is an owner whose lease is lost stopped?

| | |
|---|---|
| Bound source | databend `017e552fc2ff3879349ac953cb12c517f85d4bce` (`main`), branch `fix/tla-lock-commit-vacuum-txn` (no code change for claims) |
| Consistency review | 2026-12-04: model written against the bound source |
| Generated with | evot `tla-model` skill; TLC SHA-256 `e20447644bfabd29d6bd0fc2c0eb1473fb301c1a0e4dfe1961938ce5a191edbf` (build `master__309e489`); also passes with the repository's pinned TLC 1.7.4 |
| Last TLC run | 2026-12-04: 5/5 checks; N=3 explores 5,215 distinct states |

## Modeled logic
- Claim: `segment_claim_api.rs::create_segment_claim`, `list_segment_claims`, `delete_segment_claim`
- Keeper: `segment_claim.rs::SegmentClaimHolder::start` (`on_renew_failed` is `ctx.kill`), `lease_keeper.rs::LeaseKeeper`
- Use: `interpreter_table_recluster.rs::execute_recluster`, `coordination_manager.rs::try_segment_claim`

## Safety properties
- `NoOverlappingLiveOwners`: two owners with live claims never share a segment.
- `LoserLeavesNoClaim`: a claim that lost has deleted its record.
- `NoCommitAfterLeaseLoss`: an owner never commits after its renewal failed.

A round can end with every claim lost or failed (`witness_loss_without_owner`); RECLUSTER retries with a new candidate set, which costs progress but not safety.

Bounds and abstractions are in `model.json` `scope`, the action-to-code map in `source_map`, and the findings in `audit`.

## Run
```bash
cd tests/nox
nox -s tla -- tla/segment_claim
```
