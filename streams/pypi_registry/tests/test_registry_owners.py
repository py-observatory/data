"""The owners of a project: the accounts that hold a role on it and the organization that
it belongs to, as PyPI's JSON API gives them beside a release.

The first tests read a reply. The others run a stream on a fake GitHub and a fake PyPI,
and the last of them start from a stream whose published databases were made before the
registry kept owners.
"""

import dataclasses
import json
from contextlib import closing
from pathlib import Path

import pytest

from obskit.release import prepare_asset
from obskit.sqlite import table_counts
from pypi_registry.records import Owners, project_owners
from pypi_registry.run import RecordsReport
from pypi_registry.simple import project_json_url, project_url, version_url
from pypi_registry.store import (
    DELTA_SCHEMA,
    STATE_SCHEMA,
    open_db,
    open_delta,
    open_state,
)
from run_helpers import (
    BASE_NOVEMBER,
    CURRENT,
    DELTA,
    NOVEMBER,
    PART_NOVEMBER,
    STATE,
    Stream,
    dist,
    page,
    publish_sets,
    release,
    reply,
    restored_differences,
    written,
)

BOOTSTRAP = "2026-11-02T06:00:00Z"
SWEPT_AT = "2026-11-02T12:00:00Z"
LATER = "2026-11-02T18:00:00Z"
LATEST = "2026-11-02T21:00:00Z"
OLD = "2026-01-01T00:00:00Z"
NEW = "2026-11-02T17:00:00Z"


def swept(tmp_path: Path, *pages: dict, day: str = "2026-11-02") -> Stream:
    """A stream that a bootstrap built on `day` and a sweep read in full from `pages`."""
    stream = Stream(tmp_path)
    projects = {body["name"]: body["meta"]["_last-serial"] for body in pages}
    stream.run(f"{day}T06:00:00Z", 100, projects, bootstrap=True)
    stream.sweep(f"{day}T12:00:00Z", pages=pages)
    stream.pypi.requests.clear()
    return stream


def old_release(name: str, serial: int, *, yanked: bool = False) -> dict:
    """The page of a project whose only release is from before the bootstrap."""
    return page(
        name, serial, dist(f"{name}-1.0.tar.gz", OLD, yanked=yanked), versions=["1.0"]
    )


def requested(stream: Stream) -> list[str]:
    return [url for url, _ in stream.pypi.requests]


def owners_of(stream: Stream) -> list[tuple]:
    """The owners in the published state."""
    return (
        stream.open(CURRENT, STATE)
        .execute("SELECT * FROM owners_current ORDER BY name, incarnation")
        .fetchall()
    )


def owner_rows(stream: Stream) -> list[tuple]:
    """The owners rows of the open delta, in order."""
    return [
        row[1:] for row in written(stream.open(CURRENT, DELTA), 0) if row[0] == "owners"
    ]


# ---- a reply


def test_the_owners_of_a_reply():
    document = reply(
        "demo", "1.0", 7, "bob", "Ada", maintainers=("eve",), organization="acme"
    )

    # Each role has its accounts, both in order, so that the same owners are the same
    # text whatever order PyPI lists them in.
    assert project_owners(document) == Owners(
        organization="acme",
        roles='{"Maintainer":["eve"],"Owner":["Ada","bob"]}',
        serial=7,
    )


def test_a_project_with_no_account_has_no_roles():
    assert project_owners(reply("demo", "1.0", 7)) == Owners(None, "{}", 7)


def test_a_reply_that_does_not_give_the_owners_says_nothing_of_them():
    # That is not the same as a project that nobody owns.
    assert project_owners(release("demo", "1.0")) is None


@pytest.mark.parametrize(
    "change",
    [
        pytest.param({"ownership": []}, id="not an object"),
        pytest.param({"ownership": None}, id="null"),
        pytest.param({"ownership": {"organization": None}}, id="no roles"),
        pytest.param(
            {"ownership": {"organization": 1, "roles": []}}, id="organization"
        ),
        pytest.param(
            {"ownership": {"organization": None, "roles": ["ada"]}}, id="role"
        ),
        pytest.param(
            {"ownership": {"organization": None, "roles": [{"role": "Owner"}]}},
            id="no user",
        ),
        pytest.param(
            {"ownership": {"organization": None, "roles": [{"role": "", "user": "a"}]}},
            id="empty role",
        ),
        pytest.param(
            {
                "ownership": {
                    "organization": None,
                    "roles": [{"role": "Owner", "user": "ada@example.com"}],
                }
            },
            id="an address for an account",
        ),
        pytest.param({"last_serial": None}, id="no serial"),
        pytest.param({"last_serial": True}, id="a serial that is no number"),
    ],
)
def test_owners_of_the_wrong_shape_are_refused(change):
    with pytest.raises(ValueError, match="a release's JSON"):
        project_owners({**reply("demo", "1.0", 7, "ada"), **change})


# ---- the daily run


def test_a_new_release_brings_the_owners_with_its_record(tmp_path):
    stream = swept(tmp_path, old_release("demo", 10))
    grown = page(
        "demo",
        20,
        dist("demo-1.0.tar.gz", OLD),
        dist("demo-2.0.tar.gz", NEW),
        versions=["1.0", "2.0"],
    )
    stream.pypi.add(version_url("demo", "2.0"), body=reply("demo", "2.0", 20, "ada"))

    report = stream.run(LATER, 110, {"demo": 20}, pages=[grown])

    # One reply gives the record and the owners, so nothing more is asked for.
    assert requested(stream)[1:] == [project_url("demo"), version_url("demo", "2.0")]
    assert (report.versions_fetched, report.owners) == (1, 1)
    assert owner_rows(stream) == [("demo", 1, None, '{"Owner":["ada"]}')]
    assert owners_of(stream) == [("demo", 1, None, '{"Owner":["ada"]}')]
    assert stream.manifest().coverage["owners"] == 1
    assert restored_differences(stream) == []


def test_a_change_with_no_new_release_asks_for_the_owners(tmp_path):
    stream = swept(tmp_path, old_release("demo", 10))
    url = version_url("demo", "1.0")
    stream.pypi.add(url, body=reply("demo", "1.0", 20, "ada"), times=1)
    stream.run(LATER, 110, {"demo": 20}, pages=[old_release("demo", 20)])
    assert requested(stream)[1:] == [project_url("demo"), url]
    assert owner_rows(stream) == [("demo", 1, None, '{"Owner":["ada"]}')]

    # The project moves again with the same owners, which writes no row, and then a
    # second account joins and the project moves to an organization, which does.
    stream.pypi.add(url, body=reply("demo", "1.0", 30, "ada"), times=1)
    report = stream.run(
        "2026-11-02T19:00:00Z", 120, {"demo": 30}, pages=[old_release("demo", 30)]
    )
    assert report.owners == 0
    assert len(owner_rows(stream)) == 1
    stream.pypi.add(
        url,
        body=reply("demo", "1.0", 40, "ada", maintainers=("eve",), organization="acme"),
        times=1,
    )
    report = stream.run(LATEST, 130, {"demo": 40}, pages=[old_release("demo", 40)])

    assert report.owners == 1
    after = ("demo", 1, "acme", '{"Maintainer":["eve"],"Owner":["ada"]}')
    assert owner_rows(stream) == [("demo", 1, None, '{"Owner":["ada"]}'), after]
    assert owners_of(stream) == [after]
    times = stream.open(CURRENT, DELTA).execute("SELECT observed_at FROM owners")
    assert times.fetchall() == [(LATER,), (LATEST,)]
    assert restored_differences(stream) == []


def test_a_reply_older_than_the_project_is_not_used(tmp_path):
    stream = swept(tmp_path, old_release("demo", 10))
    # The page is at serial 20, and the reply is a copy from before that.
    stream.pypi.add(version_url("demo", "1.0"), body=reply("demo", "1.0", 19, "ada"))

    report = stream.run(LATER, 110, {"demo": 20}, pages=[old_release("demo", 20)])

    assert (report.changed, report.owners) == (1, 0)
    assert owners_of(stream) == []


@pytest.mark.parametrize("status", [404, 410])
def test_owners_that_pypi_does_not_have_write_nothing(tmp_path, status):
    stream = swept(tmp_path, old_release("demo", 10))
    stream.pypi.add(version_url("demo", "1.0"), status=status)

    report = stream.run(LATER, 110, {"demo": 20}, pages=[old_release("demo", 20)])

    assert (report.changed, report.owners) == (1, 0)
    assert owners_of(stream) == []


def test_another_projects_owners_are_refused(tmp_path):
    stream = swept(tmp_path, old_release("demo", 10))
    stream.pypi.add(version_url("demo", "1.0"), body=reply("other", "1.0", 20, "ada"))
    published = stream.writes()

    with pytest.raises(ValueError, match="is a release of 'other', not of 'demo'"):
        stream.run(LATER, 110, {"demo": 20}, pages=[old_release("demo", 20)])

    assert stream.writes() == published


def test_a_project_with_no_file_is_not_asked_about(tmp_path):
    # PyPI's JSON API has no page for a project with no release.
    stream = swept(tmp_path, page("demo", 10))

    stream.run(LATER, 110, {"demo": 20}, pages=[page("demo", 20)])

    assert requested(stream)[1:] == [project_url("demo")]


def test_a_name_registered_again_has_owners_of_its_own(tmp_path):
    stream = swept(tmp_path, old_release("demo", 10))
    stream.pypi.add(
        version_url("demo", "1.0"), body=reply("demo", "1.0", 20, "ada"), times=1
    )
    stream.run(LATER, 110, {"demo": 20}, pages=[old_release("demo", 20)])
    stream.run("2026-11-02T19:00:00Z", 120, {})
    # A removed project keeps the owners that it had, and is not counted.
    assert owners_of(stream) == [("demo", 1, None, '{"Owner":["ada"]}')]
    assert stream.manifest().coverage["owners"] == 0

    taken = page("demo", 130, dist("demo-9.0.tar.gz", NEW), versions=["9.0"])
    stream.pypi.add(version_url("demo", "9.0"), body=reply("demo", "9.0", 130, "eve"))
    stream.run(LATEST, 130, {"demo": 130}, pages=[taken])

    assert owners_of(stream) == [
        ("demo", 1, None, '{"Owner":["ada"]}'),
        ("demo", 2, None, '{"Owner":["eve"]}'),
    ]
    assert stream.manifest().coverage["owners"] == 1
    assert restored_differences(stream) == []


# ---- the records pass


def test_the_records_pass_takes_the_owners_with_the_record(tmp_path):
    stream = swept(tmp_path, old_release("alpha", 10), old_release("beta", 20))
    for name, user in (("alpha", "ada"), ("beta", "bob")):
        stream.pypi.add(version_url(name, "1.0"), body=reply(name, "1.0", 20, user))

    report = stream.records(LATER)

    assert report == RecordsReport(
        processed=2, recorded=2, missing=0, refused=0, left=0, owners=2
    )
    assert requested(stream) == [version_url(n, "1.0") for n in ("alpha", "beta")]
    assert owners_of(stream) == [
        ("alpha", 1, None, '{"Owner":["ada"]}'),
        ("beta", 1, None, '{"Owner":["bob"]}'),
    ]
    assert restored_differences(stream) == []

    # A project with its record and its owners has nothing more to ask for.
    stream.pypi.requests.clear()
    assert stream.records(LATEST).processed == 0
    assert requested(stream) == []


def test_a_project_with_its_record_is_read_again_for_its_owners(tmp_path):
    stream = swept(tmp_path, old_release("alpha", 10))
    # The first reply gives no owners, as the registry read every reply once.
    stream.records(LATER, releases=[("alpha", "1.0")])
    assert owners_of(stream) == []
    stream.pypi.add(version_url("alpha", "1.0"), body=reply("alpha", "1.0", 10, "ada"))

    report = stream.records(LATEST)

    assert report == RecordsReport(
        processed=1, recorded=0, missing=0, refused=0, left=0, owners=1
    )
    # The record is there already, and a second one would be a key of the month twice.
    kinds = [row[0] for row in written(stream.open(CURRENT, DELTA), 0)]
    assert kinds.count("record") == 1
    assert owners_of(stream) == [("alpha", 1, None, '{"Owner":["ada"]}')]


def test_a_project_with_only_yanked_files_is_read_at_its_own_page(tmp_path):
    stream = swept(tmp_path, old_release("alpha", 10, yanked=True), page("beta", 20))
    stream.pypi.add(project_json_url("alpha"), body=reply("alpha", "1.0", 10, "ada"))

    report = stream.records(LATER)

    # alpha has no current release to name, and beta has no release at all.
    assert requested(stream) == [project_json_url("alpha")]
    assert (report.processed, report.owners, report.left) == (2, 1, 0)


def test_owners_that_make_no_sense_are_refused_and_the_pass_goes_on(tmp_path):
    stream = swept(tmp_path, old_release("alpha", 10), old_release("beta", 20))
    stream.records(LATER, releases=[("alpha", "1.0"), ("beta", "1.0")])
    odd = {**reply("alpha", "1.0", 10), "ownership": "ada"}
    stream.pypi.add(version_url("alpha", "1.0"), body=odd)
    stream.pypi.add(version_url("beta", "1.0"), body=reply("beta", "1.0", 20, "bob"))

    report = stream.records(LATEST)

    assert (report.refused, report.owners) == (1, 1)
    assert owners_of(stream) == [("beta", 1, None, '{"Owner":["bob"]}')]


# ---- a stream from before the registry kept owners


def as_before(stream: Stream, coverage: dict | None = None) -> None:
    """Take the owners out of what the stream has published, as a run from before the
    registry kept them left it: the state, the open delta and the base copy of the month
    lack the tables, and the manifest's coverage does not count them. `coverage` is put
    over the rest of it."""
    entries = stream.entries()
    for name in (STATE, DELTA, BASE_NOVEMBER):
        entry = entries[name]
        db = stream.expand(entry.tag, name)
        table = "owners" if name == DELTA else "owners_current"
        with closing(
            open_db(db, DELTA_SCHEMA if name == DELTA else STATE_SCHEMA)
        ) as conn:
            conn.execute(f"DROP TABLE {table}")
            conn.commit()
        classes = {name: info.history_class for name, info in entry.tables.items()}
        del classes[table]
        packed, made = prepare_asset(
            db, db.parent, tag=entry.tag, role=entry.role, classes=classes
        )
        stream.replace_asset(entry.tag, name, packed)
        entries[name] = dataclasses.replace(
            made, period=entry.period, closed=entry.closed
        )
    manifest = stream.manifest()
    kept = {key: value for key, value in manifest.coverage.items() if key != "owners"}
    stream.replace_manifest(
        dataclasses.replace(
            manifest,
            assets=[entries[asset.name] for asset in manifest.assets],
            coverage={**kept, **(coverage or {})},
        )
    )


def test_a_month_begun_without_owners_goes_on_and_closes(tmp_path):
    stream = swept(tmp_path, old_release("demo", 10), day="2026-11-29")
    as_before(stream)
    before = stream.github.asset_bytes(NOVEMBER, BASE_NOVEMBER)

    # 11-30 seals a delta that has no table of owners, and begins one that has.
    stream.pypi.add(version_url("demo", "1.0"), body=reply("demo", "1.0", 10, "ada"))
    report = stream.records("2026-11-30T06:00:00Z")

    assert (report.recorded, report.owners) == (1, 1)
    assert restored_differences(stream) == []
    # 12-01 rebuilds November from its base copy and both deltas, and merges the deltas.
    stream.run("2026-12-01T06:00:00Z", 110, {"demo": 10})

    counts = table_counts(stream.expand(NOVEMBER, PART_NOVEMBER))
    assert (counts["owners"], counts["release_records"]) == (1, 1)
    assert owners_of(stream) == [("demo", 1, None, '{"Owner":["ada"]}')]
    # What was published is never replaced.
    assert stream.github.asset_bytes(NOVEMBER, BASE_NOVEMBER) == before


@pytest.mark.parametrize("daily_first", [False, True], ids=["records", "a daily run"])
def test_a_pass_begun_without_owners_starts_again_once(tmp_path, daily_first):
    names = ["alpha", "beta", "gamma"]
    stream = swept(tmp_path, *(old_release(name, 10) for name in names))
    publish_sets(stream, {2027: ["beta"]})
    stream.records("2026-11-02T13:00:00Z", releases=[(n, "1.0") for n in names])
    as_before(stream, {"records_after": "gamma", "records_left": 5})
    for name in names:
        stream.pypi.add(version_url(name, "1.0"), body=reply(name, "1.0", 10, "ada"))
    if daily_first:
        stream.run(LATER, 110, dict.fromkeys(names, 10))
    stream.pypi.requests.clear()

    # The place that it left says nothing of the owners before it, so the pass goes back
    # to the most downloaded projects and then to the first name.
    report = stream.records("2026-11-02T19:00:00Z", max_seconds=1.5)

    assert requested(stream) == [version_url(n, "1.0") for n in ("beta", "alpha")]
    assert (report.owners, report.left) == (2, 1)
    assert stream.manifest().coverage["records_after"] == "alpha"

    # From then on a run goes on from its place, as before.
    stream.pypi.requests.clear()
    stream.records(LATEST)
    assert requested(stream) == [version_url("gamma", "1.0")]


def test_only_the_tables_of_the_owners_are_added_to_an_old_database(tmp_path):
    for open_it, schema, table, other in (
        (open_state, STATE_SCHEMA, "owners_current", "meta"),
        (open_delta, DELTA_SCHEMA, "owners", "serials"),
    ):
        old, broken = tmp_path / f"{table}-old.db", tmp_path / f"{table}-broken.db"
        open_db(old, schema, create=True).close()
        open_db(broken, schema, create=True).close()
        with closing(open_db(old, schema)) as conn:
            made = conn.execute("SELECT sql FROM sqlite_master ORDER BY 1").fetchall()
            conn.execute(f"DROP TABLE {table}")
            conn.commit()
        with closing(open_db(broken, schema)) as conn:
            conn.execute(f"DROP TABLE {other}")
            conn.commit()

        open_it(old).close()

        # The table is made as the schema makes it, since the month's merge refuses
        # deltas whose schemas differ.
        with closing(open_db(old, schema)) as conn:
            found = conn.execute("SELECT sql FROM sqlite_master ORDER BY 1").fetchall()
        assert found == made
        # A database that lacks another table is not the registry's.
        with pytest.raises(ValueError, match=f"lacks {other}"):
            open_it(broken)


def test_the_roles_are_json(tmp_path):
    stream = swept(tmp_path, old_release("alpha", 10))
    stream.pypi.add(
        version_url("alpha", "1.0"),
        body=reply("alpha", "1.0", 10, "ada", "bob", maintainers=("eve",)),
    )
    stream.records(LATER)

    ((_, _, _, roles),) = owners_of(stream)
    assert json.loads(roles) == {"Owner": ["ada", "bob"], "Maintainer": ["eve"]}
