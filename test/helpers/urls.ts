const BASE = process.env.TEST_DATABASE_URL ?? 'postgres://lab:lab@localhost:55432/lab';

export const TEMPLATE_DB = 'lab_template';
export const ADMIN_URL = dbUrl('postgres');

export function dbUrl(name: string, base = BASE): string {
  const url = new URL(base);
  url.pathname = `/${name}`;
  return url.toString();
}
