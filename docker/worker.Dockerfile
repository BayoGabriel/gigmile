FROM node:20-alpine
WORKDIR /app
COPY package.json package-lock.json tsconfig.base.json ./
COPY shared/package.json shared/tsconfig.json ./shared/
COPY database/package.json database/tsconfig.json ./database/
COPY kafka/package.json kafka/tsconfig.json ./kafka/
COPY worker-service/package.json worker-service/tsconfig.json ./worker-service/
RUN npm ci --workspaces --include-workspace-root
COPY shared ./shared
COPY database ./database
COPY kafka ./kafka
COPY worker-service ./worker-service
RUN npm run -w shared build && npm run -w database build && npm run -w kafka build && npm run -w worker-service build
WORKDIR /app/worker-service
CMD ["node", "dist/src/index.js"]
