FROM node:22-alpine
RUN apk add --no-cache ffmpeg
WORKDIR /app
COPY package*.json ./
RUN npm install --omit=dev && npm cache clean --force
COPY src ./src
COPY scripts ./scripts
USER root
RUN mkdir -p /recordings && chown node /recordings
USER node
CMD ["node", "src/signaling/server.js"]
