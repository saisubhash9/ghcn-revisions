"""The revision report: how often NOAA really changes GHCN-Daily, from the nightly captures (`ghcn report`).

Each night, every partition is checked once. NOAA either has not republished it since (same_generation),
republished it with identical rows under new file names (renamed), or republished it with different rows
(changed). Only a changed partition is diffed, and its audit says exactly what changed. The report counts
those outcomes per night and totals the audit of every published version, separating changes to past years
from changes to the current one.
"""

from __future__ import annotations

import duckdb

from .store import GOOD_OUTCOMES


def revisions(db: duckdb.DuckDBPyConnection, live: int | None = None) -> dict:
    """`live` is the version CURRENT names: after a crash right after the swap it is live but still 'pending'
    until the next publish records it, and its changes count."""
    # Nights are UTC dates of the checks. A partition checked more than once a night (a retry, a manual run)
    # counts once, by what NOAA did that night: changed if any check saw a change, else renamed if any saw a
    # new generation, else the last outcome. Taking only the last check would lose a change seen earlier.
    nights = db.execute(
        """WITH per_partition AS (
               SELECT (checked_at AT TIME ZONE 'UTC')::DATE AS night, year, element,
                      CASE WHEN bool_or(outcome = 'changed') THEN 'changed'
                           WHEN bool_or(outcome = 'renamed') THEN 'renamed'
                           WHEN bool_or(outcome = 'baseline') THEN 'baseline'
                           ELSE arg_max(outcome, checked_at) END AS outcome
                 FROM checks GROUP BY ALL)
           SELECT night,
                  count(*)                                         AS checked,
                  count(*) FILTER (WHERE outcome = 'baseline')     AS baseline,
                  count(*) FILTER (WHERE outcome = 'same_generation') AS not_republished,
                  count(*) FILTER (WHERE outcome = 'renamed')      AS renamed,
                  count(*) FILTER (WHERE outcome = 'changed')      AS changed,
                  count(*) FILTER (WHERE outcome NOT IN (SELECT unnest($good::VARCHAR[]))) AS failed
             FROM per_partition GROUP BY night ORDER BY night""",
        {"good": list(GOOD_OUTCOMES)},
    ).fetchall()
    columns = ["night", "checked", "baseline", "not_republished", "renamed", "changed", "failed"]
    per_night = [dict(zip(columns, row, strict=True)) for row in nights]

    totals = db.execute(
        """SELECT count(*) FILTER (WHERE kind = 'insert'),
                  count(*) FILTER (WHERE kind = 'update' AND old_value IS DISTINCT FROM new_value),
                  count(*) FILTER (WHERE kind = 'update' AND old_value IS NOT DISTINCT FROM new_value),
                  count(*) FILTER (WHERE kind = 'retract'),
                  -- history: a reading from a year before the one the version was published in
                  count(*) FILTER (WHERE c.year < year(v.created_at AT TIME ZONE 'UTC')),
                  count(DISTINCT station_id)
             FROM changes c JOIN versions v USING (version)
            WHERE v.status = 'published' OR v.version = $live""",
        {"live": live},
    ).fetchone()
    held = db.execute("SELECT count(*) FROM publishes WHERE kind = 'held'").fetchone()[0]
    published = db.execute(
        "SELECT count(*) FROM versions WHERE status = 'published' OR version = $live", {"live": live}
    ).fetchone()[0]

    republished = sum(n["renamed"] + n["changed"] for n in per_night)
    changed = sum(n["changed"] for n in per_night)
    return {
        "report": "revisions",
        "first_night": per_night[0]["night"] if per_night else None,
        "last_night": per_night[-1]["night"] if per_night else None,
        "nights": len(per_night),
        # After each partition's first capture, NOAA republished one (new UUID) this many times...
        "republished": republished,
        # ...and this many of those changed any row. The rest were renames (G2: 0 rows changed).
        "changed": changed,
        "renamed": republished - changed,
        "published_versions": published,
        "audit": {
            "inserts": totals[0],
            "value_corrections": totals[1],
            "flag_only_changes": totals[2],
            "withdrawals": totals[3],
            "in_past_years": totals[4],  # of all the rows above: readings from before the publishing year
            "stations": totals[5],
        },
        "held_back": held,
        "per_night": per_night,
    }
