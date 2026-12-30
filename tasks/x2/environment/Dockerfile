# Environment of task X2: the starting tree at /app with the tools its build needs.
#
# Both builds take the TypeScript 5.6.3 package from the same released asset.
# Extract only the compiler. The simulator and its archive stay out of the final image.
ARG ICB_TOOLCHAIN=docker.io/congraaa/infracraftbench:toolchain-abd627d7
ARG ICB_X2_SIMULATOR_TOOLS=docker.io/congraaa/infracraftbench:x2-simulator-tools-cca1e47f-f304b88a

FROM ${ICB_X2_SIMULATOR_TOOLS} AS donor_x2_simulator_tools
FROM ${ICB_TOOLCHAIN} AS assets
COPY --from=donor_x2_simulator_tools \
     /infracraftbench-assets/assets.tar.gz /tmp/assets.tar.gz
RUN mkdir /opt/typescript \
 && tar -xzf /tmp/assets.tar.gz -C /tmp typescript-5.6.3.tgz \
 && tar -xzf /tmp/typescript-5.6.3.tgz --strip-components=1 --no-same-owner -C /opt/typescript

FROM ${ICB_TOOLCHAIN}
COPY --from=assets /opt/typescript/ /opt/typescript/
ENV PATH=/opt/typescript/bin:$PATH
WORKDIR /app
COPY app/ /app/
