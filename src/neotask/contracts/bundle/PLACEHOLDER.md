# Generated Contracts Bundle

This directory is generated at build time; do not commit contract files here.

Run `python scripts/sync_contracts_bundle.py --version 0.4.0` to fetch the
pinned HelpenX Shared Contracts bundle from https://contracts.helpenx.com and
embed it into wheel/sdist builds. Source checkouts without a generated bundle
load the same version from the site into the local cache on first use.
