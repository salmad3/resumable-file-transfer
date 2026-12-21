# When can B take over?

A broken replication link can leave writer A running. Even a failed
application probe is ambiguous because [replicated requests](cluster.md)
wait for B to replay their commits. The [controller](../cluster/fence.py)
checks A's reachability independently and can promote B only after the
hypervisor confirms that A has stopped.

## Arm one transition

In the [partition drill](../cluster/partition.py), A replicates to its
synchronous standby B, which forwards WAL to C. Only B can take over.
One controller owns all the guest processes, disables automatic restarts
and reaches each guest over a management path outside the network under
test. A fourth guest provides the client path.

Before each network cut, the [PostgreSQL provider](../cluster/hosts.py)
checks that B is A's only synchronous standby. After the service has
acknowledged a write, the provider creates a restore point on A and
waits for B and C to replay through it. The resulting plan binds the
guest IDs, PostgreSQL system identifier, timeline and WAL position.
The position is a lower bound. Check later writes against client receipts.

## Observe the decision

| Observation | Controller action |
| --- | --- |
| A answers the probe from C, even if A rejects connections | Reset the failure count. |
| B is streaming, C is disconnected, a receiver is reconnecting or replay trails the barrier | Wait within the deadline. |
| A fails the probe, B has lost its upstream and C still streams from B | Count a sample after checking both replicas and their replay positions. |
| An identity, timeline or role changes, replay regresses or a management call fails | Refuse the transition. |

Only an explicit no-response result from `pg_isready` counts as a failed
probe. Each management call has its own timeout, and `watch` checks the
decision deadline between calls. The full cut requires three consecutive
qualifying samples and one final probe of A.

The controller checks the plan again and claims the timeline. It records
the shutdown request before killing the original QEMU process. After
confirming that the process exited, the controller checks B and C again,
records the promotion request and verifies the fence before promoting B.

A `promoted` journal entry means that readiness checks are pending.
B must accept writes on the next timeline and C must be synchronous and
replay a fresh restore point from B. Only a final power check permits
`watch` to return a `ready` receipt. The caller then moves the writer
connection and reconciles [interrupted requests](cluster.md#what-a-reply-tells-you).

## If the controller stops

The provider accepts only the latest plan and the directory that owns
the guests. Before attempting shutdown, the controller creates a hard
link from the journal to `.fence-<system_id>-<timeline>` and syncs the
directory. Only one attempt can create the link. A process crash leaves
the claim in place, even if the controller lost the reply to a promotion.
On macOS the journal also requests a full device flush. The drill tests
process crashes and leaves recovery from physical power loss unmeasured.

If a request may have reached the hypervisor or database, keep ingress
closed. A deadline can expire with A already off or B already writable.
Inspect power state independently and check the roles and timelines.
Preserve the claim and rebuild divergent replicas from the confirmed
writer. Never clear a claim to retry an uncertain promotion.

The drill tears down the guests and their temporary directory together.
The local claim coordinates one hypervisor. Separate control hosts need
a shared authority for writer changes, durable records and a fence that
survives loss of the management host.

Run the [decision tests](../cluster/test_fence.py) from the repository root.

```sh
python3 -B -m unittest discover -s cluster -p test_fence.py -v
```
