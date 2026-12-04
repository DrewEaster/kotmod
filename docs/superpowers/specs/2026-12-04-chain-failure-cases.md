# The chain and its anchor: every failure case

Written 4 Dec 2026 for the founder, against kotmod 0.5.0 as built on branch `hash-chain-0.5.0`, and against Tailscript's build 5 plan (`2026-12-03-post-quantum-build-5-chain.md`), which provides the real anchor (the signer).

The database and the anchor are two stores with no shared transaction. This document walks through every point where a write or a read can fail or interleave with another, and says what state each one leaves and who repairs it. Four items at the end were open: one is a gap the dual write can't fully close, and three are things build 5's plan must change. The founder has decided all four.

## The moving parts

**A chained write** (`AggregateManager.handleChainedOnce`) goes:

1. **Read.** Ask the anchor for its view (the confirmed head and the pending proposals), then read the database in one consistent snapshot (events, state, command record), then verify.
2. **Decide.** Pure, no I/O.
3. **Propose.** If the command raised an anchored event, send `(n, L(n))` to the anchor. No transaction is open.
4. **Commit.** One tight database transaction: the version check, state, events with their links, projections, command record.
5. **Confirm.** Tell the anchor `(n, L(n))` is real. Best-effort: a failure is logged, the command still succeeds.

If step 4 fails before its commit is issued (the version check, the round-trip check, a projection, any error inside the transaction), the write certainly did not commit, so kotmod **withdraws** `(n, L(n))` instead of confirming it. If the commit itself fails, or the command is cancelled while it runs, the write may have committed, so the proposal is left pending. Withdrawing is best-effort too: a failure is logged, and the command's own error propagates unchanged.

**A verified read** (`verifiedState`, and step 1 of every write) reads the anchor first and the database second, then checks:
- locally: every link recomputes, no gaps, the state's fingerprint matches the last event;
- against the anchor: the confirmed head isn't past the database, the link at the confirmed head matches, every state change after the confirmed head is covered by an anchored event, and the last anchored event past the confirmed head is among the pending proposals.

If that pending proposal is found, the reader confirms it (the "heal").

**The promises the anchor must keep** (in `ChainAnchor`'s KDoc). Everything below relies on them:
- **A1.** A proposal is durably stored before `propose` returns, and any `view` that starts after that sees it (or a confirmed head at or past it).
- **A2.** Pending proposals are never evicted or replaced; only a confirm at or past their sequence, or a withdraw of that exact head, drops them. A withdraw never touches the confirmed head, and the anchor keeps a record of what was withdrawn.
- **A3.** Confirm only moves forward, is idempotent, and only confirms a head that was proposed.
- **A4.** Only the main app can propose, confirm or withdraw.

## Why the reader's tamper verdict is a proof, not a timing guess

The worrying case: a reader sees an anchored event in the database that is past the confirmed head and not among the pending proposals. Is that tampering, or a writer the reader caught mid-flight?

Every legitimate event's propose **returned before its commit started** (step 3 before step 4). So if the reader's database read saw the commit, the propose had already returned. By A1, any view that starts after that sees the proposal. The reader's *next* view starts after its database read, so it must see the proposal, or a confirmed head at or past it.

So a legitimate event is always matched by the second read. kotmod reports tampering only after **three** reads in a row find the same unmatched head, which is one more than the proof needs. The verdict depends on ordering, not on timing: a slow network or a slow signer can't make a legitimate event look forged.

If the head keeps moving (other writers keep committing), the reader starts its count again each time. After 10 reads in all it gives up with a retryable conflict (`ChainHeadMovedException`), never an alarm.

## Writer failures

| # | What fails | What's left behind | Outcome |
|---|---|---|---|
| W1 | Propose fails (signer down or unreachable) | Nothing | The command fails; nothing written. Holds and dispenses need the signer (the design accepts this). |
| W2 | Propose is stored, but its answer is lost (or it throws for any other reason) | Nothing: the proposal is withdrawn | The command fails; nothing written. No transaction was started, so nothing can have committed, and kotmod withdraws the head (a no-op if it was never stored). If the withdraw fails too, or the propose timed out on kotmod's side but reached the anchor only after the withdraw, a stale proposal is left. It's harmless: readers ignore it (they look only for proposals that match the database), the next confirm at or past `n` drops it, and until then build 5's sweep flags it as unexplained (see G1). See G2. |
| W3 | Propose OK, then the commit loses the version check (another writer took `n`) | Nothing: the proposal is withdrawn | An ordinary conflict: `handle` re-reads and retries. If the withdraw fails, a stale proposal is left, as W2. |
| W4 | Propose OK, then the transaction fails before its commit (database error, projection failure, round-trip check) | Nothing: the proposal is withdrawn | The command fails; nothing written. If the withdraw fails, a stale proposal is left, as W2. |
| W4a | Propose OK, then the commit itself fails, or the process dies before the commit finishes | A pending proposal at `n`, and either event `n` (it committed) or nothing | The outcome is unknown, so kotmod leaves the proposal pending. If it committed, this is W5 and the next read confirms it. If not, it's a stale proposal, as W2, and build 5's sweep alerts on it (see G1). Withdrawing here would be wrong: if the write did commit, the next reader would raise a false `ANCHORED_EVENT_NOT_PROPOSED`. |
| **W5** | **Commit OK, then confirm fails or the process dies** | **The database holds `n`; the anchor's confirmed head is behind; `L(n)` is pending** | **The asked-about case; it has its own section below.** |
| W6 | Confirm arrives late, after a later head was confirmed | Nothing | A no-op (A3). Before the fix, a late confirm could move the head backwards and cause a false alarm. |
| W7 | Command raises no anchored event | No propose or confirm | A plain database write under the version check. kotmod refuses it up front (`IllegalStateException`) if it would change the state's fingerprint. |
| W8 | Command runs inside an outer transaction | Nothing | Refused before anything happens, so a network call never holds a transaction open. |

### W5 in full: committed, but the confirm never arrived

**The state.** The database holds event `n`. The anchor has `L(n)` pending, and its confirmed head is still at an earlier sequence.

**The caller.** If only the confirm failed, the command returns success. If the process died, the caller sees an error even though the command committed. If the caller retries with the same command id, kotmod finds the recorded answer and returns success without writing again. Tailscript must retry with the same command id.

**Every later read is correct.** The next reader of this aggregate (a check, a page, or the next command, since every command starts with a verified read) does the following:
1. It sees event `n` past the confirmed head.
2. It finds `L(n)` among the pending proposals.
3. It accepts the chain and confirms `n` on the writer's behalf.

**If the heal fails too.** The reader logs it and carries on. The read itself is valid, and the reader after it tries again.

**What the window does *not* allow:**
- **Editing event `n`, or anything before it.** The link would no longer match `L(n)`, and nothing else is pending at `n`.
- **Inserting a forged event `n+1`.** It has no proposal, and only the main app can propose (A4).
- **Swapping in a losing writer's stale proposal.** An attacker would have to produce an event whose hash equals that proposal's link. The loser's event was never stored, so that means inverting SHA-256.

**What it does allow: see G1.**

## Races between writers

| # | Interleaving | Outcome |
|---|---|---|
| X1 | Two writers read `n-1`, both propose `n` (different links) | Both are pending, and neither replaces the other (A2). One commits; the other loses the version check, withdraws its proposal (W3) and retries from `n`. The winner's confirm drops anything left at or before `n`. |
| X2 | A slow writer proposes `n` after the winner has already **confirmed** `n` | The anchor refuses it. kotmod's contract: throw `ChainHeadMovedException`, a conflict that `handle` retries. kotmod also withdraws the refused head, which is a no-op since it was never stored. (Build 5's signer answers `Stale` instead; see G4.) |
| X3 | Writer A's confirm of `n` and writer B's propose of `n+1` cross | They are independent. B's proposal is past A's head, so it's pending. Either confirm can land first; A3 keeps the head moving forward only. |
| X4 | Many writers at once on one aggregate | Each conflict round, at least one writer commits. With the default 5 retries, up to 6 simultaneous writers are certain to finish. A 7th may get `OptimisticConcurrencyException` with nothing written. That's 0.4's existing behaviour; raise `maxConflictRetries` for more. |
| X5 | A healing reader and the original writer both confirm `n` | Idempotent (A3): the same result either way. |

## Readers racing writers

| # | Interleaving | Outcome |
|---|---|---|
| R1 | The reader's view is taken before a writer proposes, and its database read after the commit | The reader sees an unmatched anchored event and reads again. By the proof above, the second read matches it. |
| R2 | A writer commits in the middle of the reader's database read | The read is bracketed by the aggregate's version: it reads the version, then everything else, then the version again. If the version moved, it reads again (up to 3 times, then `OptimisticConcurrencyException`). It never mixes two versions, which would otherwise look like `STATE_MISMATCH`. |
| R3 | Writers keep committing anchored events throughout the read | The unmatched head changes each time, so nothing counts toward tampering. After 10 reads, a retryable conflict. |
| R4 | The signer service is down | In build 5, the view comes from a read-only database view, not the service, so reads keep working. Healing confirms fail quietly and are logged. Anchored writes fail (W1). |

## Not fixed in advance (and fine)

Which of two racing writers wins, and how many retries it takes, depends on timing, exactly as in 0.4. Every case above ends in one of three outcomes:
- **committed and verifiable;**
- **retried;**
- **refused with nothing written.**

None of them loses an accepted write, accepts a forged one, or leaves a chain that later reads as tampered when it wasn't.

## Open items

**G1. During W5's window, deleting the newest event goes unnoticed.** Someone with write access to the database could do this between the commit and the heal:
1. delete event `n` (and its command record);
2. put the state back the way it was.

The anchor's confirmed head is `n-1` and matches. A pending proposal at `n` with no event behind it looked exactly like W2 or W4 (a commit that failed), so nobody could tell it apart from a normal failure.

This is the irreducible cost of two stores. It can be made small, but not zero.

The window exists only when a confirm is lost, and closes at the next read. If nobody reads the prescription again, it stays open, though there's then also nothing reading the missing event.

*Recommendation (founder), for build 5:*
- retry the confirm a few times before giving up;
- add a small task that asks the signer for proposals pending more than a minute and runs `verifiedState` on those aggregates, which heals them.

That shrinks the window from "until someone next looks" to about a minute.

*Decided (founder, 4 Dec 2026):*
- kotmod's `ChainAnchor` gains `withdraw`. A writer withdraws its proposal whenever its write definitely did not commit (W2, W3, W4), and the anchor keeps a record of withdrawn proposals.
- Build 5's sweep alerts on an unexplained proposal: pending, never confirmed, never withdrawn, and with no event in the database. A deletion during W5's window then raises an alert.
- What's left: a crash between propose and the end of the commit (W4a), a withdraw that failed, or a propose that reached the anchor after its withdraw (W2), also leaves an unexplained proposal. Those are alerted for a person to look at, not silently ignored. They should be rare.

**G2. A prescription can get permanently stuck.** Build 5's signer keeps at most 8 pending proposals per sequence and never deletes them. Only a confirm at or past `n` clears them, and that needs a commit at `n`. Suppose 8 commands in a row propose `n` and then fail to commit (W2 or W4), for example:
- a projection insert refusing a reused hold id (build 5's decision 3 relies on that);
- a database outage.

After that, every future propose at `n` is refused (`TOO_MANY_PENDING`), so nothing can ever commit at `n`. The prescription can take no more holds or dispenses until the team corrects the stream.

*Decided (founder, 4 Dec 2026):* drop the per-sequence limit. Each pending row then costs only storage, and since failed writes now withdraw theirs (G1), one is left behind only by an unknown commit (W4a), a withdraw that failed, or a propose that reached the anchor after its withdraw (W2). The signer can alert when a sequence gathers more than 8. Expiring old proposals instead would bring back a race: a write that stalled past the expiry would commit with no proposal, and readers would raise a false alarm.

**G3. Build 5's unanchored state changes will be refused.** kotmod 0.5.0 refuses any command that changes the state's fingerprint without raising an anchored event (the fix for the critical finding). Build 5's decision 7 leaves these unanchored:
- `PrescriptionCreated`;
- `PaperRecordCreated`;
- `RecordPracticeConfirmed`;
- `RecordFlagged`.

Creation always changes the state. A creating command will therefore fail unless it also raises an anchored event in the same command, such as the first `CodeIssued`. The other two fail if they change what the state keeps.

Build 5 must either raise an anchored event in those commands, or anchor those events. Its decision 12 ("creation isn't anchored") was written before this rule existed. *Decided (my call, founder accepted 4 Dec 2026):* the creating command raises an anchored event (the first `CodeIssued`) or the event is anchored.

**`PrescriptionChecked` is fine.** Build 5 already takes checks out of the state (its test: "a check changes nothing the state keeps"), so a plain check never needs the signer.

**G4. A stale proposal: the signer answers `Stale` (build 5), where kotmod's contract says throw.** Both are safe. With `Stale`, the write goes ahead and loses the version check, because a confirmed `n` means `n` was committed. With a throw, it retries one step sooner.

If the database had been wound back, `Stale` would let the write commit a different event at `n`. The next read would then catch it as `ANCHOR_LINK_MISMATCH`, which is a correct alarm.

*Decided (my call, founder accepted 4 Dec 2026):* keep it simple and match the contract. `SignerAnchor` maps `Stale` to `ChainHeadMovedException`.
