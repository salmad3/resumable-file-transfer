-- Run once as the database administrator in a dedicated database.
-- Give the application login membership in transfer_api only.
BEGIN;
CREATE ROLE transfer_owner NOLOGIN;
CREATE ROLE transfer_api NOLOGIN;
GRANT pg_read_all_stats TO transfer_owner;
CREATE SCHEMA transfer AUTHORIZATION transfer_owner;
SET LOCAL ROLE transfer_owner;

CREATE TABLE transfer.policy (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    max_entries integer NOT NULL CHECK (max_entries BETWEEN 1 AND 4096)
);

CREATE TABLE transfer.object (
    tenant text NOT NULL,
    digest text NOT NULL,
    bytes integer NOT NULL CHECK (bytes BETWEEN 0 AND 67108864),
    published boolean NOT NULL,
    PRIMARY KEY (tenant, digest)
);

-- Pack tiny appends into bounded pages. A range read needs at most 17 pages.
CREATE TABLE transfer.page (
    tenant text NOT NULL,
    digest text NOT NULL,
    seq integer NOT NULL CHECK (seq BETWEEN 0 AND 1023),
    data bytea NOT NULL CHECK (octet_length(data) BETWEEN 1 AND 65536),
    PRIMARY KEY (tenant, digest, seq),
    FOREIGN KEY (tenant, digest) REFERENCES transfer.object ON DELETE CASCADE
) WITH (
    -- A resumed PUT can replace the final page. Reclaim its old TOAST
    -- chunks earlier and pace background writes alongside replica replay.
    toast.autovacuum_vacuum_scale_factor = 0.05,
    toast.autovacuum_vacuum_cost_limit = 80,
    toast.autovacuum_vacuum_cost_delay = 5
);
-- Each native adapter submits a single autocommit statement. The API role
-- never needs table privileges. Authentication happens in the adapter.
CREATE FUNCTION transfer.apply(
    org text, actor text, capacity integer, command text, body bytea,
    OUT result text, OUT payload bytea
) RETURNS record
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    args text[] := string_to_array(command, ' ');
    op text := args[1];
    name text := args[2];
    item transfer.object%ROWTYPE;
    exists_already boolean;
    total integer;
    pos integer;
    n integer;
    consumed integer := 0;
    take integer;
    actual text;
    slot integer;
    reserved boolean := false;
BEGIN
    result := 'ERR IO';
    payload := ''::bytea;
    -- Never route a request to an independent local store when the
    -- database is read-only, asynchronous, or missing its designated peer.
    IF pg_is_in_recovery()
       OR current_setting('fsync') <> 'on'
       OR current_setting('full_page_writes') <> 'on'
       OR current_setting('synchronous_commit') <> 'remote_apply'
       OR current_setting('transaction_isolation') <> 'read committed'
       OR current_setting('synchronous_standby_names') = ''
       OR NOT EXISTS (SELECT FROM pg_stat_replication
                      WHERE state = 'streaming' AND sync_state IN ('sync', 'quorum'))
       OR NOT EXISTS (SELECT FROM transfer.policy WHERE max_entries = capacity)
    THEN
        RETURN;
    END IF;
    -- A connected standby can stop applying WAL. Three long waits
    -- indicate a shard-wide stall. Avoid feeding more requests into
    -- SyncRep after the clients have disconnected. Simultaneous calls
    -- can still race this check, so cap the service login separately.
    IF EXISTS (SELECT FROM pg_stat_activity
               WHERE datname = current_database() AND usename = session_user
                 AND wait_event = 'SyncRep'
                 AND query_start < statement_timestamp() - interval '2 seconds'
               OFFSET 2) THEN
        RETURN;
    END IF;
    IF org IS NULL OR actor IS NULL OR org !~ '^[a-z0-9_-]{1,64}$'
       OR actor !~ '^[a-z0-9_-]{1,64}$' OR command IS NULL
       OR octet_length(command) > 447 OR body IS NULL OR name IS NULL
    THEN
        result := 'ERR BAD';
        RETURN;
    END IF;

    result := 'ERR BAD';
    IF name !~ '^[0-9a-f]{64}$' OR op NOT IN ('STAT','GET','PUT','ABORT')
       OR cardinality(args) <> (CASE op WHEN 'PUT' THEN 5 WHEN 'GET' THEN 4 ELSE 2 END)
       OR (op <> 'PUT' AND octet_length(body) <> 0)
    THEN
        RETURN;
    END IF;
    IF op IN ('PUT','GET') THEN
        IF args[3] !~ '^(0|[1-9][0-9]{0,7})$' OR args[4] !~ '^(0|[1-9][0-9]{0,7})$'
        THEN RETURN; END IF;
        IF op = 'PUT' THEN
            IF args[5] !~ '^(0|[1-9][0-9]{0,6})$' THEN RETURN; END IF;
            total := args[3]::integer;
            pos := args[4]::integer;
            n := args[5]::integer;
            IF total > 67108864 OR pos + n > total OR n > 1048576
               OR n <> octet_length(body) OR (n = 0 AND total <> 0)
            THEN RETURN; END IF;
        ELSE
            pos := args[3]::integer;
            n := args[4]::integer;
            IF pos > 67108864 OR n NOT BETWEEN 1 AND 1048576 THEN RETURN; END IF;
        END IF;
    END IF;

    -- Serialize quota decisions and state changes across all frontends.
    -- Subsequent statements take fresh snapshots at READ COMMITTED.
    IF op IN ('STAT','GET') THEN
        PERFORM pg_advisory_xact_lock_shared(hashtextextended('transfer/' || org, 0));
    ELSE
        PERFORM pg_advisory_xact_lock(hashtextextended('transfer/' || org, 0));
    END IF;

    SELECT * INTO item FROM transfer.object WHERE tenant = org AND digest = name;
    exists_already := FOUND;
    -- Only a logged mutation can return directly. Reads and no-ops
    -- need a transactional WAL marker to wait for the same replay barrier.
    <<request>>
    BEGIN
        IF op = 'STAT' THEN
            IF NOT exists_already THEN result := 'ERR MISSING';
            ELSIF item.published THEN result := 'OK DONE ' || item.bytes;
            ELSE result := 'OK PART ' || item.bytes;
            END IF;
            EXIT request;
        ELSIF op = 'GET' THEN
            IF NOT exists_already OR NOT item.published THEN result := 'ERR MISSING'; EXIT request; END IF;
            IF pos > item.bytes THEN result := 'ERR OFFSET'; EXIT request; END IF;
            n := least(n, item.bytes - pos);
            IF n > 0 THEN
                SELECT substring(string_agg(data, ''::bytea ORDER BY seq)
                                 FROM (pos % 65536) + 1 FOR n) INTO payload
                FROM transfer.page
                WHERE tenant = org AND digest = name
                  AND seq BETWEEN pos / 65536 AND (pos + n - 1) / 65536;
                IF octet_length(payload) IS DISTINCT FROM n THEN
                    RAISE EXCEPTION 'incomplete object';
                END IF;
            END IF;
            result := format('OK DATA %s %s', item.bytes, n);
            EXIT request;
        ELSIF item.published THEN
            result := 'ERR EXISTS';
            EXIT request;
        ELSIF op = 'ABORT' THEN
            IF NOT exists_already THEN result := 'ERR MISSING'; EXIT request; END IF;
            DELETE FROM transfer.object WHERE tenant = org AND digest = name;
            result := 'OK';
            RETURN;
        END IF;

        IF pos <> coalesce(item.bytes, 0) THEN result := 'ERR OFFSET'; EXIT request; END IF;
        IF NOT exists_already AND (SELECT count(*) FROM transfer.object WHERE tenant = org) >= capacity THEN
            result := 'ERR FULL';
            EXIT request;
        END IF;
        -- Bound simultaneous large digest buffers across the whole database.
        -- The two-key lock space does not overlap the tenant locks.
        IF pos + n = total AND total > 4194304 THEN
            FOR slot IN 1..2 LOOP
                reserved := pg_try_advisory_xact_lock(87218, slot);
                EXIT WHEN reserved;
            END LOOP;
            IF NOT reserved THEN result := 'ERR BUSY'; EXIT request; END IF;
        END IF;
        IF NOT exists_already THEN
            INSERT INTO transfer.object VALUES (org, name, pos + n, pos + n = total);
        END IF;
        WHILE consumed < n LOOP
            take := least(65536 - ((pos + consumed) % 65536), n - consumed);
            INSERT INTO transfer.page AS p VALUES (
                org, name, (pos + consumed) / 65536, substring(body FROM consumed + 1 FOR take)
            ) ON CONFLICT (tenant, digest, seq)
              DO UPDATE SET data = p.data || excluded.data;
            consumed := consumed + take;
        END LOOP;
        IF pos + n = total THEN
            SELECT encode(sha256(coalesce(string_agg(data, ''::bytea ORDER BY seq), ''::bytea)), 'hex')
            INTO actual FROM transfer.page WHERE tenant = org AND digest = name;
            IF actual <> name THEN
                DELETE FROM transfer.object WHERE tenant = org AND digest = name;
                result := 'ERR DIGEST';
                RETURN;
            END IF;
            result := 'OK DONE ' || total;
        ELSE
            result := 'OK PART ' || (pos + n);
        END IF;
        IF exists_already THEN
            UPDATE transfer.object SET bytes = pos + n, published = (pos + n = total)
            WHERE tenant = org AND digest = name;
        END IF;
        RETURN;
    END request;
    PERFORM pg_logical_emit_message(true, 'transfer', ''::text);
END;
$$;
REVOKE ALL ON FUNCTION transfer.apply(text,text,integer,text,bytea) FROM PUBLIC;
GRANT USAGE ON SCHEMA transfer TO transfer_api;
GRANT EXECUTE ON FUNCTION transfer.apply(text,text,integer,text,bytea) TO transfer_api;
COMMIT;
