# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The Osprey controller. Start it with python3 -m coordinator.

One thread, the supervisor, runs the jobs: only it calls agents and touches the shared volume. The threads of the HTTP
server read and change state in memory. Platform.changed guards that state and is never held during I/O, so the API
answers while an agent or the volume does not.
"""
