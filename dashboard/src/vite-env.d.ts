/// <reference types="vite/client" />

interface ImportMetaEnv {
  readonly VITE_JAEGER_URL?: string;
  readonly VITE_GRAFANA_URL?: string;
  readonly VITE_RABBITMQ_URL?: string;
}
