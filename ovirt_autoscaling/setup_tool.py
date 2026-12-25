"""
`ovirt-autoscaling-setup`: installation tasks.

    ovirt-autoscaling-setup db upgrade    bring the database to the newest migration

More tasks (database and SSO client in the engine) come with the packaging.
"""
import argparse
import sys


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="ovirt-autoscaling-setup", description=__doc__.split("\n")[1])
    commands = parser.add_subparsers(dest="command", required=True)
    db = commands.add_parser("db", help="database tasks").add_subparsers(dest="db_command", required=True)
    db.add_parser("upgrade", help="bring the database to the newest migration")

    args = parser.parse_args(argv)
    if args.command == "db" and args.db_command == "upgrade":
        from ovirt_autoscaling.db import migrate

        migrate.migrate()
    return 0


if __name__ == "__main__":
    sys.exit(main())
