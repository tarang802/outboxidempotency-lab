export interface Loop {
  stop(): Promise<void>;
}

export function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal?.aborted) return resolve();
    const t = setTimeout(done, ms);
    function done() {
      clearTimeout(t);
      signal?.removeEventListener('abort', done);
      resolve();
    }
    signal?.addEventListener('abort', done, { once: true });
  });
}

/** Runs `body` until `stop()` aborts its signal; `stop()` resolves when it has returned. */
export function startLoop(body: (signal: AbortSignal) => Promise<void>): Loop {
  const ac = new AbortController();
  const done = body(ac.signal);
  return {
    async stop() {
      ac.abort();
      await done;
    },
  };
}
