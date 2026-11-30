-- The regional lease (ADR 0027): one row, renewed by the active region every 5 s with a 20 s TTL. The epoch is
-- the fencing token: a decision commits only if the epoch it was made under is still the current one.
CREATE TABLE IF NOT EXISTS region_lease (
    name        text PRIMARY KEY,               -- 'decisions'
    holder      text NOT NULL,                  -- region id, e.g. 'ap-south-1'
    epoch       bigint NOT NULL,                -- fencing token, +1 on every change of holder
    expires_at  timestamptz NOT NULL
);

-- acquire or renew: succeeds for the current holder, or for anyone once the lease has expired
-- (parameters: :region, :ttl_seconds); returns the epoch to stamp on every decision transaction
INSERT INTO region_lease AS l (name, holder, epoch, expires_at)
VALUES ('decisions', :'region', 1, now() + make_interval(secs => :ttl_seconds))
ON CONFLICT (name) DO UPDATE
   SET holder = EXCLUDED.holder,
       epoch = CASE WHEN l.holder = EXCLUDED.holder THEN l.epoch ELSE l.epoch + 1 END,
       expires_at = EXCLUDED.expires_at
 WHERE l.holder = EXCLUDED.holder OR l.expires_at < now()
RETURNING epoch;
