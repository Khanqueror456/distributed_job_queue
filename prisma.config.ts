import { defineConfig, env } from 'prisma/config';

try {
  process.loadEnvFile();
} catch {
  // Ignore if .env is absent in container/CI environments
}

export default defineConfig({
  schema: 'prisma/schema.prisma',
  migrations: {
    path: 'prisma/migrations',
  },
  datasource: {
    url: env('DATABASE_URL'),
  },
});