"""Create service tokens and their hashes.

A service token lets a web server read one project without a user login,
e.g. a public data portal. The token goes into the web server's config
(nginx: ``proxy_set_header Authorization "Bearer <token>";``), its hash
into the project config (``service_tokens`` / ``API_PROJECT_<ID>_SERVICE_TOKENS``,
or ``API_SERVICE_TOKENS`` without projects).

Usage::

    freva-rest-token new          # a new token and its hash
    freva-rest-token hash TOKEN   # the hash of an existing token
    freva-rest-token key          # a key for API_JOBGATE_TOKEN_KEY
"""

import argparse
import sys
from typing import List, Optional

from .projects.access import hash_token, is_service_token, new_service_token


def main(argv: Optional[List[str]] = None) -> int:
    """Run the command line interface."""
    parser = argparse.ArgumentParser(
        prog="freva-rest-token", description="Create freva-rest service tokens."
    )
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("new", help="Create a new token and print it and its hash.")
    hash_cmd = commands.add_parser("hash", help="Print the hash of a token.")
    hash_cmd.add_argument("token", help="The service token (frv_...).")
    commands.add_parser(
        "key", help="Create a key that encrypts the users' jobgate tokens."
    )
    args = parser.parse_args(argv)
    if args.command == "key":
        from .tools.secret import new_key

        print(new_key())
        return 0
    if args.command == "new":
        token = new_service_token()
        print(f"token: {token}")
        print(f"hash:  {hash_token(token)}")
        return 0
    if not is_service_token(args.token):
        print("Not a service token: they start with frv_", file=sys.stderr)
        return 1
    print(hash_token(args.token))
    return 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
