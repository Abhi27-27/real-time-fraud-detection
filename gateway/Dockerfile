# The gateway as a container. Built and started by docker-compose.yml (service "gateway").
FROM node:22-slim
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY tsconfig.json ./
COPY src ./src
COPY scripts ./scripts
COPY test ./test
# node runs the TypeScript directly through the tsx loader; node is the main process, so
# "docker compose stop" reaches our Ctrl+C handler and the gateway shuts down cleanly
CMD ["node", "--import", "tsx", "src/index.ts"]
