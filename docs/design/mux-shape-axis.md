# The mux shape axis: moving a session between stream level and packet level

Status: built, see `pkg/router/mux_shape_converge.go` and the `mux.shape`
setting. Designed 2026-09-23 against develop `1b0d46a4d`.

The operator's requirement: *"the shape of the routes being multiplexed needs
to be able to change dynamically. routes need to be able to change from stream
level to packet level or vice versa, trivially ... and it should be possible to
work with a variety of different multiplexing configurations along this axis
which can perform similarly but may look very different from each other."*

Packet-level legs exist for **privacy and instant fail-over**, not throughput.
A shape that spends chains on legs will move less data than the same chains
spent on tunnels; that cost is accepted and is not a reason to refuse a move.

Companion docs: `docs/design/standby-tunnel-pool.md` (the pool),
`docs/design/leg-rehome.md` (the chain move), and
`docs/design/route-multiplexing-test-plan.md` (the live campaign).

## 1. The shape model

A session is one (app, exit) pair. It owns a multiset of **tunnels** — route
groups the dialling app marked `tunnelRoleActive`, each carrying a
`yamux.Session` — plus a **standby pool** of route groups holding one chain
each (`pkg/router/pool_arbiter.go:tunnelRoleActive`, `standbyTunnel`).

Each tunnel `T_i` has `n_i ≥ 1` legs. The **shape** is `(k; n_1…n_k)`, written
`k x n` when uniform. `4x1` is pure stream level: four tunnels, no packet
striping. `1x4` is pure packet level: one tunnel, four legs. `2x2` is today's
default. The **chain budget** is

    C = Σ n_i + |pool|

and every shape move conserves `C`. Only dialling and closing change it.

### The four primitive moves

| move | meaning | today |
|---|---|---|
| standby → leg | compose | **exists**: `pool_arbiter.go:poolArbiterStepExcluding` → `leg_rehome.go:rehomeChain`, falling back to `GrowMuxFromPool` when the peer drops the re-home packet; provenance in `rg.poolTaken` via `notePoolLegTaken` |
| leg → standby | decompose | **in flight** (`feat/leg-rehome-reverse`). On develop `releasePoolLegs` → `releaseLegByTransport` **closes the transport**: `C` drops by one |
| standby → tunnel | promote | **exists**, app side: `pkg/skysocks/client_live_ops.go:reconcileActiveSet` → `client.go:promoteBestStandby`, and the discretionary `tunnel_promoter.go:maybePromote` → `promoteTunnel`; event `tunnel_promoted` |
| tunnel → standby | demote (park) | **exists but destroys chains**: `client.go:parkTunnel` marks the session standby, and the router's `pool_arbiter.go:shedLegsForStandby` then closes *every leg above the first* |

Two of the four conserve `C`. Both failures are the same failure: a leg that
stops being a leg is closed rather than handed back. Land the reverse re-home
and demotion becomes "decompose to one leg, then park" — no new mechanism.

## 2. One knob: `mux.shape`

Register `mux.shape` in `pkg/router/routersettings/catalog.go` beside
`PoolActiveWidth` (line 167). Grammar:

    auto | <k>x<n> | <n1>,<n2>,…        e.g. auto, 2x2, 4x1, 1x4, 2,1,1

Default `auto`. Live-settable through `skywire cli route settings`, per-app via
`--app`, exactly like `pool.active_width`. The catalog has no string kind today
(`RegisterMin` / `RegisterZeroable` / `RegisterBool` / `RegisterList`), so a
`RegisterEnum` is the first thing the implementation adds.

The value is a **target**, never an assertion. Convergence obeys:

- **I1** never leave fewer than `pool.min_standby` in the pool — the check
  already in `poolArbiterStepExcluding` (`len(cands)-1 < PoolMinStandby`).
- **I2** no two legs of one tunnel on one first hop (`pool_legs.go:poolPlanAdmitted`,
  `TestWarmRoutePool_DedupByFirstHop`).
- **I3** no two *active tunnels* on one first hop (#5137,
  `TestPoolArbiterNeverPutsTwoActiveTunnelsOnOneFirstHop`).
- **I4** converge **only** by the four moves. Dial only when the pool is below
  `pool.min_standby`; close only when it is above its cap.
- **I5** one move per arbiter tick per session (`poolArbiterRound`), and a
  compose still waits out `pool.leg_interval` (`poolTakeDue`).
- **I6** `k ≥ 1`, `n_i ≥ 1`. A tunnel never reaches zero legs — which is why
  demotion must decompose first, not park first.
- **I7** never demote a tunnel that is carrying a stream; reuse
  `worstIdleActive` and the rule proven by
  `TestPromoter_NeverSwapsWhileTheActiveTunnelCarriesAStream`.
- **I8** `pool.freeze` and `tunnel.freeze_active` (`pkg/skysocks/settings.go`)
  freeze shape convergence too. An operator hold outranks the target.

Since 2026-12-30 the app alone changes k. The router used to promote and park
tunnels too, and when both sides parked their own choice a session could end
with no active tunnel in the router's view. The router now moves only legs, and
a tunnel the app parks gives its extra legs back to the pool.

## 3. The `auto` policy

`auto` is today's behaviour, restated as a shape:

| signal | source | target |
|---|---|---|
| no load, `pool.compose_idle=true` | `poolIdleWidth` (`pool_arbiter.go:214`) | `k = tunnel.count`, `n = pool.active_width` |
| load sustained above `pool.load_min_bps`, or `forwardFanoutActive` latched | `poolLoadSignal` (`:264`) | widen `n` to `muxWidthTarget` (`:183`) |
| idle past `pool.leg_release` | `releasePoolLegs` (`:540`) | narrow `n` back to `poolIdleWidth` |

With `pool.active_width=2` and `pool.compose_idle=true`, `auto` resolves to
today's `tunnel.count x 2`. **The default shape is bit-for-bit what develop
does now.**

What happens to the existing knobs:

| knob | under `mux.shape=auto` | under an explicit shape |
|---|---|---|
| `pool.active_width` | unchanged, it *is* the auto width | derived from `n`; ignored |
| `mux.app_width` | unchanged per-app override | derived; explicit shape wins |
| `tunnel.count` (skysettings) | unchanged | derived from `k` |
| `pool.compose_idle` | unchanged: holds `n` while idle | ignored — an explicit shape is always held |
| `pool.min_standby`, `pool.leg_interval`, `pool.leg_release`, `pool.allow_duplicate_route` | unchanged | unchanged — these govern *how* it converges, not *what to* |

Nothing is removed. An operator who never touches `mux.shape` sees no change.

Since 2026-12-30 a routing policy can name a shape too, in the `session_shape`
of its decision. `preset:adaptive`, the default policy, asks for `4x2`. An
explicit `mux.shape` wins over it, and `auto` means the policy's shape if there
is one. Under a policy shape one leg of a tunnel is active and the others are
spares for the download, which the exit sends. The client sends an upload over
all of them, with the code that serves a tunnel without a policy
(`pkg/router/unidir.go`). Small writes go over the leg with the lowest latency,
and an upload that keeps its window full for 300 ms uses the others too. Legs with
more than twice the latency are left out, and when none is near enough only the room
of the first leg counts. Once the first leg stays full for 2 s it is slow. Then each
leg with a latency below the send-to-ack delay of the first one is used as well. The
client keeps a short send queue for each leg (`pkg/router/leg_send_queue.go`),
without a policy too. A leg with 64 KB that its connection has not taken is full,
and the next frame goes to another leg. A retransmit uses the same queues, so the
reader of the acks never waits for a slow leg. A frame is sent again only when its last
copy is overdue. That time starts when the copy is written to the connection. It is the
send-to-ack delay of its leg times the reorder factor, and it doubles with each copy,
up to eight times. The copy goes to the leg where it arrives first, which counts the
oldest frame a leg has not proven to deliver. The acks of a download leave a leg on
which an upload waits by the same measure. The window from the acks still counts
beside the queue, because a TCP connection takes megabytes before its leg is full. It
also measures what each leg gives the download
(`pkg/router/leg_direction.go`). A download that gets slow moves when its leg
goes back to the pool, because the exit always sends on its first leg of a class.

In a tunnel with a direct and a multihop leg the client tells the exit which
class to use (`pkg/router/leg_download_class.go`), with the packet of the
operator's direction pin. Without it the exit moves downloads to the direct leg
after a large upload, whatever that leg gives. The speed of a leg is what it
delivers after the first MiB of a burst, and all tunnels of a session share it.
An unknown leg gets one download as a trial. The leg that loses is tried again
after 4 minutes, and that wait doubles up to 16. A tunnel counts on half of a leg
that another tunnel uses. The mux event of both moves is `download_moved`.

The client also measures what each leg delivers to an upload
(`pkg/router/leg_upload_rate.go`). That is the bytes that the peer acked over the time
from the first byte sent, so acks that come together do not look like a fast leg. The
newest upload replaces the speed. One that was slow because the leg got little to send
does not count as slow.

The proxy keeps uploads on the tunnel where the last ones were good, as its connections
are warm (`pkg/skysocks/tunnel_upload_pick.go`). It moves them when another tunnel
measured at least 1.25 times faster. It sends no upload just to measure a tunnel, as each
of those cost a whole slow upload. The second upload to a target decides where they start.
That is the tunnel of the first one, or the one with the shortest round trip over a multihop
leg if that is at least 5% shorter. A direct leg does not count there, because it is near
whatever it gives. Only when an upload gets less than a quarter of a long download do the
next ones go to a tunnel that had none yet.
Nothing tells that a new stream is an upload, so this is for targets that got an upload
in the last hour and served no large download in it.

An upload starts when more than 256 KB were written without a pause of 250 ms
(`pkg/router/leg_upload_pick.go`). It then takes the leg that measured fastest for
uploads, of either class, and smaller writes keep the leg of the class. All tunnels of
a policy session share these speeds for 10 minutes. Without any known speed it starts on a
multihop leg that is about as near as the direct one. A leg of unknown speed goes first
once in 4 minutes, and the known ones help as soon as its window is full. They also help
at once when the first leg gives less than half of its known speed, and the fastest one
then takes its place. While the legs share an upload, a helping leg holds no more than it
delivers until the first leg is through with its own bytes, or in three round trips. So
the end of the upload does not wait for it.

With a direct transport to the exit each tunnel holds one multihop leg first and
one direct leg second (`pkg/router/leg_direct.go`). The tunnels may share the
direct transport. All tunnels of a session use one
record of the speeds. A dial with a hop floor above 1 gets no direct leg.

Downloads are spread by the app (`pkg/skysocks/tunnel_parallel_pick.go`). One
that starts beside another counts as 4 MiB at half the best peak rate, and
tunnels whose downloads ride one first transport count as one busy path.

The promoter swaps an active tunnel that is three times slower than the best one
(`pkg/skysocks/tunnel_line_rate.go`). A tunnel that only carried its share of parallel
downloads is compared with the shares beside it before an unmeasured standby gets its
place, and the tunnel that holds the uploads is not given up for one.

The router tells the app what long downloads got from each leg (`download_bps`), and a
parallel download counts on no more than that. The peak rate alone is not enough, since
one good second keeps it up for half an hour.

A running download cannot change its tunnel, only the leg
(`pkg/router/leg_download_crawl.go`). When it gets less than a third of what its leg is
known for, in three looks of about a second, the client asks for the other class. It does
so while other tunnels are fast, unless all of them share a full line. A slow server looks
the same, so the speed of the leg is only changed when the other leg delivers more.
Otherwise the download stays where it is until it ends, and the next 4 minutes have no
such move.

The pool is meant to hold one tunnel for each disjoint route, up to `pool.size_cap` (32)
with the active ones. With `4x2` that is 4 active and 28 standby groups with 36 legs. The
app keeps this number. A split adds a group that the app does not count, so one that no
tunnel took within a minute is closed (`pkg/router/leg_reserve_release.go`), known slow
ones first, then the oldest. This waits while the standbys of the app are fewer than
`pool.min_standby` and one for each active tunnel.

The status reports a policy shape as an explicit one, with the source
`mux.shape`, because clients read that word.

## 4. Observability

`MuxInfo` (`pkg/router/route_group.go:689`) gains, next to `TunnelRole`:

- `Shape string` — the session's current shape as measured, e.g. `"2x2"`;
- `ShapeTarget string` and `ShapeSource string` (`"auto"` / `"operator"`);
- `LastMove struct{ Move, From, To, Reason string; At time.Time }`;
- `MoveCounts map[string]uint64`, keyed by the four move names.

The move names are the mux events that already exist
(`pkg/router/mux_events.go:128,129,143,144`): `pool_leg_taken`,
`pool_leg_released`, `tunnel_promoted`, `tunnel_parked`. The counters make a
shape history readable without walking the event ring.

`visor state --select mux` prints the session line first — current shape,
target, source, last move and its reason — then the per-tunnel legs it prints
today. `proxy mux info --json` carries the same fields.

Control flow and the log lines to expect:

    $ skywire cli route settings set mux.shape=4x1
    mux shape: target 2x2 -> 4x1 (route settings)
    pool_leg_released: leg on tp <id> returned to the pool as standby :30045 (shape 2x2 -> 4x1)
    tunnel_promoted:   standby :30045 -> active (shape 2x2 -> 4x1)
    mux shape: 3x1, 1 move to go
    mux shape: reached 4x1 in 3 moves

A blocked move says so rather than retrying silently:

    mux shape: 4x1 deferred; taking it would leave 1 standby and pool.min_standby=2
    mux shape: 1x4 deferred; the only standby shares first hop <pk> with leg 0 (I2)

## 5. Implementation, in order

Every PR is gated by `go test ./pkg/router -run 'TestStreamBench|TestEmu'`
(`pkg/router/emu_stream_test.go:594`) with no regression against the recorded
baseline, plus a rig smoke on the fleet before merge.

1. **Shape vocabulary, read-only.** New `pkg/router/mux_shape.go`:
   `parseShape`, `Shape.String`, `sessionShape(pool []*RouteGroup) Shape`.
   Populate `MuxInfo.Shape`. No behaviour change.
   Tests: `TestParseShapeRoundTrip`, `TestParseShapeRejectsZeroLegs`,
   `TestSessionShapeCountsTunnelsAndLegs`.
2. **The knob.** `RegisterEnum` in `routersettings`, then `MuxShape` in
   `catalog.go`; wire `route settings` and `--app`. Still advisory.
   Tests: `TestShapeKnobRejectsGarbage`, existing
   `TestCatalogNamesAreUniqueAndDotted` stays green.
3. **Conserve on release.** On top of `feat/leg-rehome-reverse`: make
   `releasePoolLegs` (`pool_arbiter.go:540`) hand the chain back as a standby
   group, keeping `releaseLegByTransport` only as the fallback when the peer
   never negotiated `CapLegRehome`.
   Tests: `TestReleaseReturnsAChainToThePoolNotTheCloser`,
   `TestChainCountConservedAcrossTakeAndRelease`.
4. **Conserve on demotion.** `shedLegsForStandby` (`:720`) decomposes each
   surplus leg through the same reverse re-home instead of closing it.
   Tests: `TestShedLegsForStandbyReturnsChainsToThePool`,
   `TestParkOfAWideTunnelConservesChains`.
5. **The converger.** `mux_shape.go:shapeStep(session, target, now)` called
   from `poolArbiterRound` (`:675`); picks at most one move per tick, checks
   I1–I8, and returns a reason when it declines. `auto` computes its target
   from §3 and reuses the current code path.
   Tests: `TestShapeStepMakesOneMovePerTick`,
   `TestShapeStepNeverBreaksMinStandby`,
   `TestShapeStepRefusesDuplicateFirstHop`, and in
   `scenarios_pool_arbiter_emu_test.go`:
   `TestEmuShapeConverges2x2To4x1`, `TestEmuShapeConverges2x2To1x4`,
   `TestEmuShapeRoundTripsBackTo2x2`.
6. **Promotion under the shape.** `reconcileActiveSet`
   (`client_live_ops.go:38`) takes `k` from the shape instead of `c.target`.
   The shape travels router→app on the per-tunnel snapshot the client already
   pulls for its capacity priors (`proxystatus.Snapshot.ShapeTunnels` /
   `ShapeSource`), and the app's freezes travel the other way as
   `mux.shape_hold`, which the visor sets for an app whose `pool.freeze` or
   `tunnel.freeze_active` is on (I8). Neither direction needs a new RPC.
   Tests: `TestReconcileActiveSetFollowsShape` beside the existing
   `TestReconcileActiveSetFollowsTunnelCount`.
7. **Surfaces.** `LastMove`, `MoveCounts`, the `visor state --select mux`
   session line, the log lines of §4.
   Tests: `TestMuxInfoReportsShapeAndLastMove`,
   `TestStateFieldSet_ShapeProjection`.

## 6. Where the code makes a move non-trivial

- **Provenance is keyed by transport.** `poolTakenLeg{tpID, from, how, at}`
  (`pool_arbiter.go:76`) and `notePoolLegTaken` (`:492`) prune by scanning
  `rg.tps` for a live transport. A chain that has been composed, released and
  composed again loses its origin port. The converger wants provenance keyed
  by **chain**, carried across both directions of the re-home.
- **Rule re-keying at the exit.** `rehomeChain` rewrites the one
  `ConsumeRule` descriptor at each edge; the intermediates are descriptorless
  and learn nothing (`docs/design/leg-rehome.md`). Decomposing a 2-leg tunnel
  therefore has to *create* a group at both edges for the departing chain —
  which is exactly what the reverse re-home builds, and why step 3 precedes
  everything else.
- **yamux session ownership.** A tunnel is a `yamux.Session` over a route
  group (`c.standby`, `c.sessionsMu`). A chain returned by a reverse re-home
  has no session. Before `promoteBestStandby` can see it, a client session
  must be opened on the fresh group — cheap, but it has to happen in the
  standby→tunnel move and not be discovered by the promoter.
- **`muxWidthTarget` takes a maximum.** `pool_arbiter.go:183` returns
  `max(selfHealTarget, app width)`, so an explicit shape *narrower* than the
  group's dial-time self-heal target can never be reached. Step 5 must derive
  `selfHealTarget` from the shape as well, or `1x4 -> 4x1` stalls at the
  self-heal floor.
- **Port allocation.** A standby tunnel is identified by its local port
  (`c.plan.port`, the `from` field, the `:30045` in every message above).
  A chain that returns to the pool takes a *new* port, so operator-facing
  output must not promise that a released leg comes back under the name it
  left with.
