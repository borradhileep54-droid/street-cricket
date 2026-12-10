FROM node:22-alpine
WORKDIR /app
COPY server.js package.json ./
COPY public ./public
ENV PORT=3000
EXPOSE 3000
VOLUME /app
CMD ["node","server.js"]
