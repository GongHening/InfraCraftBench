# Grader image of one InfraCraftBench task: the grading program with its whole environment.
#
#   tools/image/build TASK         builds it as infracraftbench-grader:<task ID in lower case>
#   grader/grade --task TASK ...
#
# The context has an exported checkout under repo/. Include the runtime inputs
# and licenses only. Host-side scoring tools and build scripts stay outside the
# image. A task that calls further system tools lists
# their Ubuntu packages in tasks/<task ID in lower case>/tests/grader.apt. TASK is the task ID in upper
# case, as the entry point compares it; the task's directory has the same name in lower case.
ARG BASE
FROM ${BASE}
ARG DEBIAN_FRONTEND=noninteractive
ARG EXTRA_APT=""
RUN if [ -n "$EXTRA_APT" ]; then \
      apt-get update && apt-get install -y --no-install-recommends $EXTRA_APT && rm -rf /var/lib/apt/lists/* \
      && echo "extra packages: $EXTRA_APT" >> /opt/infracraftbench/grader/versions.txt; \
    fi
COPY repo/LICENSE /opt/infracraftbench/repo/LICENSE
COPY repo/shared/ /opt/infracraftbench/repo/shared/
COPY repo/tasks/ /opt/infracraftbench/repo/tasks/
COPY repo/tools/image/entrypoint /opt/infracraftbench/grader/entrypoint
ARG TASK
ARG COMMIT=unknown
ARG PROFILE
RUN test -x "/opt/infracraftbench/repo/tasks/$(printf %s "${TASK}" | tr '[:upper:]' '[:lower:]')/tests/run" \
 && python3 -c 'import json, sys; sys.exit(json.load(open(sys.argv[1]))["profile"] != sys.argv[2])' \
      "/opt/infracraftbench/repo/tasks/$(printf %s "${TASK}" | tr '[:upper:]' '[:lower:]')/tests/profile.json" "$PROFILE" \
 && chmod 0755 /opt/infracraftbench/grader/entrypoint \
 && echo "task: ${TASK}" >> /opt/infracraftbench/grader/versions.txt \
 && echo "checkout: ${COMMIT}" >> /opt/infracraftbench/grader/versions.txt \
 && echo "rubric: binary-v3" >> /opt/infracraftbench/grader/versions.txt
ENV CB_TASK=${TASK}
LABEL org.infracraftbench.grader.scoring="paired-v2"
LABEL org.infracraftbench.grader.rubric="binary-v3"
LABEL org.infracraftbench.grader.profile=${PROFILE}
LABEL org.infracraftbench.grader.task=${TASK} org.infracraftbench.grader.checkout=${COMMIT}
ENTRYPOINT ["/opt/infracraftbench/grader/entrypoint"]
