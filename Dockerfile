FROM oven/bun:1.5.0-alpine
WORKDIR /app
COPY package.json ./
COPY src ./src
RUN mkdir -p /data && chown bun:bun /data
ENV NODE_ENV=production \
    CLUSTER_DATA=/data
USER bun
VOLUME /data
EXPOSE 8026
ENTRYPOINT ["bun", "src/cluster-witness.ts"]
