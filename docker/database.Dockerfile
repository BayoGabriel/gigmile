FROM node:20-alpine
WORKDIR /app
COPY package.json package-lock.json tsconfig.base.json ./
COPY database/package.json database/tsconfig.json ./database/
RUN npm ci --workspaces --include-workspace-root
COPY database ./database
WORKDIR /app/database
CMD ["npm", "run", "migrate:up"]
