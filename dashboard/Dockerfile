FROM node:22-alpine AS build
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci
COPY . .
# Links to the observability tools; empty hides the link (see src/App.tsx).
ARG VITE_JAEGER_URL
ARG VITE_GRAFANA_URL
ARG VITE_RABBITMQ_URL
RUN npm run build

FROM nginxinc/nginx-unprivileged:1.27-alpine
# The image renders templates into conf.d at start-up (see nginx/default.conf.template).
ENV NGINX_ENTRYPOINT_LOCAL_RESOLVERS=1 \
    UPSTREAM_SUFFIX=""
COPY nginx/default.conf.template /etc/nginx/templates/default.conf.template
COPY nginx/security-headers.conf /etc/nginx/snippets/security-headers.conf
COPY --from=build /app/dist /usr/share/nginx/html
EXPOSE 8080
