# Environment of task X2: the starting tree at /app with the tools its build needs.
#
# Both builds take the TypeScript 5.6.3 package from the same released asset.
# Extract only the compiler. The simulator and its archive stay out of the final image.
FROM docker.io/congraaa/infracraftbench@sha256:abd627d722bb634367fedd8967dc5621675d9ffa9fec4b1edfd05fc126f97340 AS assets
COPY --from=docker.io/congraaa/infracraftbench@sha256:f304b88a778540293513aa1a8bf20dd6680d048ccffb829c7ca4f63bc96a62c5 \
     /infracraftbench-assets/assets.tar.gz /tmp/assets.tar.gz
RUN mkdir /opt/typescript \
 && tar -xzf /tmp/assets.tar.gz -C /tmp typescript-5.6.3.tgz \
 && tar -xzf /tmp/typescript-5.6.3.tgz --strip-components=1 --no-same-owner -C /opt/typescript

FROM docker.io/congraaa/infracraftbench@sha256:abd627d722bb634367fedd8967dc5621675d9ffa9fec4b1edfd05fc126f97340
COPY --from=assets /opt/typescript/ /opt/typescript/
ENV PATH=/opt/typescript/bin:$PATH
WORKDIR /app
COPY app/ /app/
