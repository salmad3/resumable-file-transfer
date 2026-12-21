"""Match every restored publication to the original scheduled payload."""

from hashlib import sha256, shake_256

from fleet_profile import size


def prepare(app, accounts):
    # The timed workload starts with empty tenants and leaves every object.
    return None


def inventory(writer, workload, roster):
    assert roster is None
    row = writer.query("""SELECT count(*),count(DISTINCT tenant),coalesce(sum(bytes),0),
    count(*) FILTER (WHERE NOT published)
    FROM transfer.object WHERE tenant LIKE 'fleet%'""")
    expected = (
        workload["scheduled"],
        workload["tenants"],
        workload["verified_bytes"],
        0,
    )
    assert tuple(map(int, row.split("|"))) == expected
    return {"publications": expected[0], "tenants": expected[1]}


DIGESTS = """SET statement_timeout='120s';
        SET enable_hashagg=off;
        SELECT o.tenant,o.digest,o.bytes,o.published,
          encode(sha256(string_agg(p.data,''::bytea ORDER BY p.seq)),'hex'),
          min(p.seq)=0 AND max(p.seq)+1=count(*)
          AND bool_and(octet_length(p.data)=least(65536,o.bytes-65536*p.seq))
        FROM transfer.object o LEFT JOIN transfer.page p USING (tenant,digest)
        WHERE o.tenant LIKE 'fleet%'
        GROUP BY o.tenant,o.digest,o.bytes,o.published;
        """


def verify_digests(rows, workload):
    expected = set()
    tenants = workload["tenants"]
    for i in range(workload["scheduled"]):
        n = size(i, tenants)
        seed = f"{workload['run_id']}/{i}".encode()
        digest = sha256(shake_256(seed).digest(n)).hexdigest()
        expected.add(f"fleet{i % tenants}|{digest}|{n}|t|{digest}|t")
    assert len(rows) == len(expected) == workload["scheduled"] and set(rows) == expected


def after_restore(replica, workload):
    # Reassemble in page order on the fresh standby. Return only metadata.
    rows = replica.run(
        "psql -XAtqw -v ON_ERROR_STOP=1", DIGESTS, timeout=130
    ).splitlines()
    verify_digests(rows, workload)
    return {
        "restored_digests": len(rows),
        "restored_bytes": sum(int(row.split("|")[2]) for row in rows),
    }
