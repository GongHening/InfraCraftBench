"""The supervisor of a grading run.

It starts the adapter of one task (<checkout>/tasks/<id>/tests/run) on this host and corroborates what the
adapter reports with what the local Docker engine shows: which containers of the run started and were
removed, from which images, and whether the adapter's evidence covers the roles, seeds and cases the
task's profile declares. It writes the run's result.json and the receipt in .bench/.

    python3 -m supervisor --task ID --out DIR [--submission PATH]      (__main__.py)

The package uses the standard library only. Its import root is <checkout>/shared/grader.
"""
