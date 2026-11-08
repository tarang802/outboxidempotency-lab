/** Minimal client for Toxiproxy's HTTP API (https://github.com/Shopify/toxiproxy). */

export interface Toxic {
  name: string;
  type: 'latency' | 'timeout' | 'reset_peer' | 'limit_data' | 'slow_close' | 'bandwidth';
  stream?: 'upstream' | 'downstream';
  toxicity?: number;
  attributes: Record<string, number>;
}

export class Toxiproxy {
  constructor(readonly baseUrl = process.env.TOXIPROXY_URL ?? 'http://localhost:8474') {}

  private async call(method: string, path: string, body?: unknown): Promise<unknown> {
    const res = await fetch(`${this.baseUrl}${path}`, {
      method,
      headers: body === undefined ? {} : { 'content-type': 'application/json' },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    if (!res.ok && res.status !== 404) throw new Error(`toxiproxy ${method} ${path}: ${res.status} ${await res.text()}`);
    return res.status === 204 ? null : res.json().catch(() => null);
  }

  async available(): Promise<boolean> {
    try {
      const res = await fetch(`${this.baseUrl}/version`, { signal: AbortSignal.timeout(1_000) });
      return res.ok;
    } catch {
      return false;
    }
  }

  /** (Re)creates a proxy from `listen` (inside the container) to `upstream`. */
  async proxy(name: string, listen: string, upstream: string): Promise<void> {
    await this.call('DELETE', `/proxies/${name}`);
    await this.call('POST', '/proxies', { name, listen, upstream, enabled: true });
  }

  async addToxic(proxy: string, toxic: Toxic): Promise<void> {
    await this.call('POST', `/proxies/${proxy}/toxics`, { stream: 'downstream', toxicity: 1, ...toxic });
  }

  async removeToxic(proxy: string, name: string): Promise<void> {
    await this.call('DELETE', `/proxies/${proxy}/toxics/${name}`);
  }

  async remove(name: string): Promise<void> {
    await this.call('DELETE', `/proxies/${name}`);
  }
}
