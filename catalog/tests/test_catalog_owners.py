"""Who owns each project: the accounts and the organizations of the registry's state, as
the serving database links them to its projects."""

import json
from pathlib import Path

import pytest

from test_catalog_serving import DAILY_YEARS, project, registry_input, select

from catalog.serving import build_serving
from catalog_helpers import REPO, TOKEN, no_sleep
from obskit.github import GitHub
from obskit.testing import FakeGitHub

LINKS = """
SELECT p.name, a.name, l.role FROM project_account AS l
JOIN project AS p USING (project_id) JOIN account AS a USING (account_id)
ORDER BY p.name, a.name, l.role
"""
OWNERSHIP = """
SELECT p.name, o.name FROM project_ownership AS w
JOIN project AS p USING (project_id) LEFT JOIN organization AS o USING (organization_id)
ORDER BY p.name
"""


@pytest.fixture
def gh() -> GitHub:
    return GitHub(REPO, TOKEN, transport=FakeGitHub(REPO), sleep=no_sleep)


def owned(
    name: str,
    organization: str | None = None,
    *,
    incarnation: int = 1,
    now: int = 1,
    status: str = "active",
    **roles: list[str],
) -> dict:
    """The rows of a project in its incarnation `now`, with the owners that the registry
    read of its `incarnation`: `roles` gives the accounts of each role."""
    rows = project(name, "1.0", status=status)
    for table in ("projects", "versions_seen", "files", "files_current"):
        for row in rows[table]:
            row["incarnation"] = now
    rows["owners_current"] = [
        {
            "name": name,
            "incarnation": incarnation,
            "organization": organization,
            "roles": json.dumps(roles, separators=(",", ":"), sort_keys=True),
        }
    ]
    return rows


def built(gh: GitHub, tmp_path: Path, *projects: dict) -> Path:
    """The serving database of a registry of `projects`."""
    out = tmp_path / "out.db"
    registry = registry_input(gh, tmp_path, projects, [])
    build_serving(out, [registry], None, daily_years=DAILY_YEARS)
    return out


def test_accounts_are_linked_to_their_projects_by_role(gh, tmp_path):
    out = built(
        gh,
        tmp_path,
        owned("zed", Owner=["bob", "ada"], Maintainer=["eve"]),
        owned("abc", Owner=["ada"], Maintainer=["ada"]),
    )

    assert select(out, LINKS) == [
        ("abc", "ada", "Maintainer"),
        ("abc", "ada", "Owner"),
        ("zed", "ada", "Owner"),
        ("zed", "bob", "Owner"),
        ("zed", "eve", "Maintainer"),
    ]
    # Each account once, numbered in name order.
    assert select(out, "SELECT * FROM account ORDER BY account_id") == [
        (1, "ada"),
        (2, "bob"),
        (3, "eve"),
    ]


def test_a_project_of_an_organization_may_have_no_account(gh, tmp_path):
    out = built(
        gh,
        tmp_path,
        owned("django", "django"),
        owned("flask", "pallets"),
        owned("click", "pallets", Owner=["ada"]),
        owned("solo", Owner=["bob"]),
        owned("nobody"),
    )

    assert select(out, OWNERSHIP) == [
        ("click", "pallets"),
        ("django", "django"),
        ("flask", "pallets"),
        ("nobody", None),
        ("solo", None),
    ]
    assert select(out, "SELECT * FROM organization ORDER BY organization_id") == [
        (1, "django"),
        (2, "pallets"),
    ]
    assert select(out, LINKS) == [("click", "ada", "Owner"), ("solo", "bob", "Owner")]


def test_a_project_whose_owners_were_never_read_has_no_row(gh, tmp_path):
    # `new` has none, and `back` has only those of the project that had its name before.
    out = built(
        gh,
        tmp_path,
        project("new", "1.0"),
        owned("back", "acme", incarnation=1, now=2, Owner=["mallory"]),
        owned("known", Owner=["ada"]),
    )

    assert select(out, OWNERSHIP) == [("known", None)]
    assert select(out, "SELECT name FROM account") == [("ada",)]
    assert select(out, "SELECT name FROM organization") == []


@pytest.mark.parametrize("status", ["removed", "quarantined"])
def test_projects_that_pypi_took_down_name_no_one(gh, tmp_path, status):
    out = built(
        gh,
        tmp_path,
        owned("gone", "acme", status=status, Owner=["mallory", "ada"]),
        owned("kept", status="archived", Owner=["ada"]),
    )

    assert select(out, LINKS) == [("kept", "ada", "Owner")]
    assert select(out, OWNERSHIP) == [("kept", None)]
    assert select(out, "SELECT name FROM account") == [("ada",)]
    assert select(out, "SELECT name FROM organization") == []


def test_the_owners_are_carried_with_the_registry(gh, tmp_path):
    first = built(gh, tmp_path, owned("abc", "acme", Owner=["ada"]))
    registry = registry_input(gh, tmp_path, [], [], day="2026-11-03")
    unread = type(registry)(**{**vars(registry), "staged": None, "coverage": {}})
    out = tmp_path / "second.db"

    build_serving(out, [unread], first, daily_years=DAILY_YEARS)

    assert select(out, LINKS) == [("abc", "ada", "Owner")]
    assert select(out, OWNERSHIP) == [("abc", "acme")]


def test_an_accounts_projects_are_found_by_an_index(gh, tmp_path):
    out = built(gh, tmp_path, owned("abc", "acme", Owner=["ada"]))

    for query in (
        "SELECT project_id FROM project_account WHERE account_id = 1",
        "SELECT project_id FROM project_ownership WHERE organization_id = 1",
    ):
        [(*_, plan)] = select(out, f"EXPLAIN QUERY PLAN {query}")
        assert plan.startswith("SEARCH"), plan
