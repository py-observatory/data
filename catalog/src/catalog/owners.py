"""Who controls each project on PyPI: the accounts that have a role on it, and the
organization that it belongs to.

The registry's state holds, for each incarnation of a project, its organization and a
JSON object of each role with its accounts. They are split here into one row for each
account and role, so that the projects of an account can be found as well as the accounts
of a project.

The owners are given only for projects that are neither removed nor quarantined, and an
account or an organization that has no other project is not listed. PyPI shows no owners
for a project that it took down, which may have been taken down as malware, and an
account can have had a project of it by no fault of its own.
"""

import sqlite3

from catalog.stage import RegistryStage, attach_read_only

# The owners that the state holds of each project shown, by the project's number. Owners
# read of an earlier incarnation belong to a name that was removed and registered again,
# and are not the owners of the name now.
_CREATE_SHOWN = """
CREATE TEMP TABLE shown_owners AS
SELECT p.project_id, o.organization, o.roles
FROM main.project AS p
JOIN state.owners_current AS o ON o.name = p.name AND o.incarnation = p.incarnation
WHERE p.status NOT IN ('removed', 'quarantined')
"""

_INSERT_ORGANIZATIONS = """
INSERT INTO main.organization (organization_id, name)
SELECT row_number() OVER (ORDER BY organization), organization
FROM (SELECT DISTINCT organization FROM temp.shown_owners)
WHERE organization IS NOT NULL
"""

_INSERT_OWNERSHIP = """
INSERT INTO main.project_ownership (project_id, organization_id)
SELECT s.project_id, o.organization_id
FROM temp.shown_owners AS s
LEFT JOIN main.organization AS o ON o.name = s.organization
ORDER BY s.project_id
"""

_CREATE_ROLES = """
CREATE TEMP TABLE shown_roles AS
SELECT s.project_id, role.key AS role, account.value AS account
FROM temp.shown_owners AS s, json_each(s.roles) AS role, json_each(role.value) AS account
"""

_INSERT_ACCOUNTS = """
INSERT INTO main.account (account_id, name)
SELECT row_number() OVER (ORDER BY account), account
FROM (SELECT DISTINCT account FROM temp.shown_roles)
"""

_INSERT_PROJECT_ACCOUNTS = """
INSERT INTO main.project_account (project_id, account_id, role)
SELECT r.project_id, a.account_id, r.role
FROM temp.shown_roles AS r JOIN main.account AS a ON a.name = r.account
ORDER BY r.project_id, a.account_id, r.role
"""


def build_owners(con: sqlite3.Connection, stage: RegistryStage) -> None:
    """Fill `account`, `organization`, `project_ownership` and `project_account` of the
    serving database that `con` is open on, from the state that `stage` holds.

    `project` must be filled already, and the four tables must be empty. Everything is
    committed and the state is detached before this returns. An error leaves it
    attached, for the caller to close the connection on and discard the database.
    """
    attach_read_only(con, stage.state, "state")
    for statement in (
        _CREATE_SHOWN,
        _INSERT_ORGANIZATIONS,
        _INSERT_OWNERSHIP,
        _CREATE_ROLES,
        _INSERT_ACCOUNTS,
        _INSERT_PROJECT_ACCOUNTS,
        "DROP TABLE temp.shown_roles",
        "DROP TABLE temp.shown_owners",
    ):
        con.execute(statement)
    # A database cannot be detached while the transaction that read it is open.
    con.commit()
    con.execute("DETACH DATABASE state")
