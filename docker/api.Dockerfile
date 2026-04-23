FROM node:20-alpine
WORKDIR /app
COPY package.json package-lock.json tsconfig.base.json ./
COPY shared/package.json shared/tsconfig.json ./shared/
COPY database/package.json database/tsconfig.json ./database/
COPY kafka/package.json kafka/tsconfig.json ./kafka/
COPY api-service/package.json api-service/tsconfig.json ./api-service/
RUN npm ci --workspaces --include-workspace-root
COPY shared ./shared
COPY database ./database
COPY kafka ./kafka
COPY api-service ./api-service
RUN npm run -w shared build && npm run -w database build && npm run -w kafka build && npm run -w api-service build
WORKDIR /app/api-service
CMD ["node", "dist/src/index.js"]
