"""Node provisioning, isolation backends and runtime environment measurements."""


class InfraError(Exception):
    """The grader or its environment failed. The check must be retried."""
