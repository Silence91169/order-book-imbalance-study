# How snapshots, updates and sequence numbers work together (Binance USD-M)

Source: https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/How-to-manage-a-local-order-book-correctly

**Update IDs.** Binance numbers every change to a symbol's book with an increasing update ID.

**Diffs.** Every 100 ms the `@depth@100ms` stream sends one message per symbol with the changed price levels.
Each level gives the *new absolute quantity* (0 = remove the level), and the message carries:
- `U`: first update ID in this message
- `u`: last update ID in this message
- `pu`: the `u` of the previous message

**Chain check.** `pu` must equal the previous message's `u`. Example: message A has `u=160`, the next has `pu=160`: OK.
If the next has `pu=175`, the updates 161-175 never arrived: a **gap**. From then on the book may be wrong.

**Snapshot.** `GET /fapi/v1/depth?limit=1000` returns the top 1000 levels per side, plus `lastUpdateId` (say 158):
"this is the book with every update up to 158 applied".

**Joining** (book builder, task 3):
1. Drop diffs with `u < 158` (already in the snapshot).
2. The first diff applied must satisfy `U <= 158 <= u`. Re-applying updates 157-158 is harmless,
   because quantities are absolute, not +/- deltas.
3. Then follow the `pu == previous u` chain. On a gap: wait for a new snapshot and join again.
4. A diff that deletes a level we don't have is normal (the snapshot shows only 1000 levels).

**Order matters.** Connect and start recording *first*, then take the snapshot. A snapshot taken before the
stream starts leaves a hole that can never be filled.

**What the recorder does:** saves every diff with `U/u/pu`, checks the chain live, writes a `gap` event when it
breaks, and saves a snapshot after every connect, after every gap, and every 15 minutes. The 15-minute snapshots
let the book builder check itself and restart mid-day.

**Interview one-liner:** "Snapshot gives the state at ID N; diffs give every change after N; `pu` lets me prove
no diff is missing; when the proof fails I resync from a new snapshot and mark that stretch as unusable."
