import type { AddressInfo } from 'node:net';
import { buildApp } from '../../src/api/app.js';
import type { Db } from '../../src/db/pool.js';

export interface RunningApi {
  url: string;
  close(): Promise<void>;
}

/** A real listening API, so crashes surface to the client as dropped connections. */
export async function startApi(db: Db, host = '127.0.0.1'): Promise<RunningApi & { port: number }> {
  const app = buildApp({ db });
  await app.listen({ port: 0, host });
  const { port } = app.server.address() as AddressInfo;
  return { url: `http://127.0.0.1:${port}`, port, close: () => app.close() };
}

export interface PostResult {
  status: number;
  text: string;
  headers: Headers;
}

export async function postJson(
  url: string,
  body: unknown,
  headers: Record<string, string> = {},
): Promise<PostResult> {
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...headers },
    body: JSON.stringify(body),
  });
  return { status: res.status, text: await res.text(), headers: res.headers };
}

/** Like a client with a flaky connection: retry the exact same request until a response arrives. */
export async function postWithRetry(
  url: string,
  body: unknown,
  headers: Record<string, string> = {},
  maxTries = 5,
): Promise<PostResult & { tries: number }> {
  let lastErr: unknown;
  for (let tries = 1; tries <= maxTries; tries++) {
    try {
      return { ...(await postJson(url, body, headers)), tries };
    } catch (err) {
      lastErr = err;
    }
  }
  throw lastErr;
}
