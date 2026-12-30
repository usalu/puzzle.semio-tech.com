/** 🚚️ Delivers the large files of a published site: it answers `fetch` for every file of the delivery manifest by streaming its parts in order into one
 * response, keeps the parts across visits, retries broken downloads where they stopped and reports progress; in a document it also shows loading,
 * download failures and a missing WebGPU. A file that was not split is never rewrapped: the caller gets the network response itself, so the browser can
 * keep its compiled WebAssembly with the HTTP cache entry; byte progress then comes from a clone only where a clone keeps that code cache (Chromium).
 * Self-contained, because the export inlines it into the page and every module worker.
 * @see ../🟦️.ts
 * @see https://v8.dev/blog/wasm-code-caching */
function semioModuleDelivery(scope, config) {
  if (scope.__semioModuleDelivery) return scope.__semioModuleDelivery;
  const { files, protocol, name } = config;
  const native = scope.fetch.bind(scope);
  const origin = scope.location.origin;
  const documentScope = scope.document;
  const downloads = new Map();
  const listeners = new Set();
  let channel = null;
  try {
    channel = new scope.BroadcastChannel(protocol.channel);
    channel.unref?.();
    channel.onmessage = event => record(event.data);
  } catch {}
  let serial = 0;
  const partsAhead = 2;
  const record = row => {
    downloads.set(row.id, row);
    for (const listener of listeners) listener(row);
  };
  const report = row => {
    record(row);
    try { channel?.postMessage(row); } catch {}
  };
  const cache = () => scope.caches ? scope.caches.open(protocol.cache).catch(() => null) : Promise.resolve(null);
  const address = path => new URL(path.split("/").map(encodeURIComponent).join("/"), origin + "/").href;
  const cacheKey = (path, sha256) => address(path) + "?sha256=" + sha256;
  const pause = attempt => new Promise(resolve => scope.setTimeout(resolve, (config.retryDelayMs ?? 500) * 2 ** attempt));
  const open = async (part, sha256, signal) => {
    const store = await cache(), key = cacheKey(part.path, sha256);
    const held = await store?.match(key).catch(() => undefined);
    if (held) return held;
    for (let attempt = 0;; attempt++) {
      try {
        const response = await native(address(part.path), { signal });
        if (response.ok) {
          store?.put(key, response.clone()).catch(() => {});
          return response;
        }
        if (attempt + 1 >= protocol.attempts || (response.status < 500 && response.status !== 429)) return response;
      } catch (error) {
        if (signal?.aborted || attempt + 1 >= protocol.attempts) throw error;
      }
      await pause(attempt);
    }
  };
  const whole = (path, row) => row.parts.length === 1 && row.parts[0].path === path;
  const measurable = path => !path.endsWith(".wasm") || Boolean(scope.navigator?.userAgentData);
  const identify = path => path + "#" + ++serial + "#" + Math.random().toString(36).slice(2);
  const unmeasured = new WeakMap();
  const measure = async (copy, id, path, row, signal) => {
    let loaded = 0, reported = 0;
    const state = status => report({ id, path, loaded, total: row.bytes, status });
    try {
      for (const reader = copy.body.getReader();;) {
        const step = await reader.read();
        if (step.done) break;
        loaded += step.value.byteLength;
        if (loaded - reported >= 1048576) {
          reported = loaded;
          state("active");
        }
      }
      state(loaded === row.bytes ? "done" : "failed");
    } catch {
      state(signal?.aborted ? "done" : "failed");
    }
  };
  const forward = async (path, row, input, init, signal) => {
    const id = identify(path), measured = measurable(path);
    const state = (status, loaded) => report({ id, path, loaded, total: row.bytes, status });
    state("active", measured ? 0 : null);
    let response;
    for (let attempt = 0;; attempt++) {
      try {
        response = await native(input, init);
        if (response.ok || attempt + 1 >= protocol.attempts || (response.status < 500 && response.status !== 429)) break;
      } catch (error) {
        if (signal?.aborted || attempt + 1 >= protocol.attempts) {
          state(signal?.aborted ? "done" : "failed", 0);
          throw error;
        }
      }
      await pause(attempt);
    }
    if (!response.ok || !response.body) state("failed", 0);
    else if (measured) measure(response.clone(), id, path, row, signal);
    else unmeasured.set(response, { id, path, total: row.bytes, signal });
    return response;
  };
  if (!scope.navigator?.userAgentData) {
    for (const method of ["compileStreaming", "instantiateStreaming"]) {
      const compile = scope.WebAssembly?.[method];
      if (!compile) continue;
      scope.WebAssembly[method] = async (source, ...rest) => {
        const response = await source, row = unmeasured.get(response);
        const settle = status => row && report({ id: row.id, path: row.path, loaded: status === "done" ? row.total : 0, total: row.total, status });
        try {
          const result = await compile.call(scope.WebAssembly, response, ...rest);
          settle("done");
          return result;
        } catch (error) {
          settle(row?.signal?.aborted || error?.name === "LinkError" || error?.name === "RuntimeError" ? "done" : "failed");
          throw error;
        }
      };
    }
  }
  const evict = async (part, sha256) => (await cache())?.delete(cacheKey(part.path, sha256)).catch(() => false);
  const deliver = async (path, row, signal) => {
    const id = identify(path);
    let loaded = 0, index = 0, received = 0, skip = 0, failures = 0, reader = null, reported = 0;
    const state = status => report({ id, path, loaded, total: row.bytes, status });
    const fail = error => {
      state(signal?.aborted ? "done" : "failed");
      return error;
    };
    state("active");
    const ahead = new Map();
    const lookAhead = from => {
      for (let next = from + 1; next < row.parts.length && next <= from + partsAhead; next++) {
        if (ahead.has(next)) continue;
        const early = open(row.parts[next], row.sha256, signal);
        early.catch(() => {});
        ahead.set(next, early);
      }
    };
    let pending;
    try { pending = await open(row.parts[0], row.sha256, signal); } catch (error) { throw fail(error); }
    if (!pending.ok) {
      state("failed");
      return pending;
    }
    const body = new scope.ReadableStream({
      async pull(controller) {
        for (;;) {
          const part = row.parts[index];
          let step;
          try {
            if (!reader) {
              const early = ahead.get(index);
              ahead.delete(index);
              const response = pending ?? await (early ?? open(part, row.sha256, signal));
              pending = null;
              lookAhead(index);
              if (!response.ok || !response.body) throw new Error("Download failed (" + response.status + ") / Herunterladen fehlgeschlagen: " + part.path);
              reader = response.body.getReader();
              skip = received;
            }
            step = await reader.read();
            if (step.done && received !== part.bytes) throw new Error("Truncated download / Unvollständiger Download: " + part.path);
          } catch (error) {
            pending = null;
            reader = null;
            await evict(part, row.sha256);
            if (signal?.aborted || ++failures >= protocol.attempts) return controller.error(fail(error));
            await pause(failures);
            continue;
          }
          if (step.done) {
            index++;
            received = 0;
            reader = null;
            failures = 0;
            if (index < row.parts.length) continue;
            state("done");
            return controller.close();
          }
          let value = step.value;
          if (skip) {
            const dropped = Math.min(skip, value.byteLength);
            skip -= dropped;
            value = value.subarray(dropped);
            if (!value.byteLength) continue;
          }
          if (received + value.byteLength > part.bytes) {
            await evict(part, row.sha256);
            return controller.error(fail(new Error("Oversized download / Zu großer Download: " + part.path)));
          }
          received += value.byteLength;
          loaded += value.byteLength;
          if (loaded - reported >= 1048576) {
            reported = loaded;
            state("active");
          }
          return controller.enqueue(value);
        }
      },
      cancel(reason) {
        state("done");
        for (const early of ahead.values()) early.then(response => response.body?.cancel()).catch(() => {});
        return reader?.cancel(reason);
      }
    });
    return new scope.Response(body, { status: 200, headers: { "content-type": path.endsWith(".wasm") ? "application/wasm" : "application/octet-stream", "content-length": String(row.bytes) } });
  };
  scope.fetch = (input, init) => {
    const request = typeof scope.Request === "function" && input instanceof scope.Request ? input : null;
    let path = null;
    try {
      const url = new URL(request ? request.url : String(input), scope.location.href);
      if ((init?.method ?? request?.method ?? "GET").toUpperCase() === "GET" && url.origin === origin) path = decodeURIComponent(url.pathname).slice(1);
    } catch {}
    if (path === null || !Object.hasOwn(files, path)) return native(input, init);
    const row = files[path], signal = init?.signal ?? request?.signal;
    return whole(path, row) ? forward(path, row, input, init, signal) : deliver(path, row, signal);
  };
  const prune = async () => {
    const store = await cache();
    if (!store) return;
    const wanted = new Set(Object.entries(files).flatMap(([path, row]) => whole(path, row) ? [] : row.parts.map(part => cacheKey(part.path, row.sha256))));
    for (const request of await store.keys()) if (!wanted.has(request.url)) await store.delete(request);
  };
  const delivery = Object.freeze({ downloads, subscribe: listener => (listeners.add(listener), () => listeners.delete(listener)), prune });
  scope.__semioModuleDelivery = delivery;
  if (documentScope) {
    present(scope, config, delivery);
    prune().catch(() => {});
  }
  return delivery;

  function present(window, { protocol, name }, delivery) {
    const document = window.document;
    let stored = null;
    try { stored = window.localStorage.getItem("ui.chrome.locale"); } catch {}
    const preferred = [stored, ...(window.navigator.languages ?? [])].map(tag => String(tag ?? "").slice(0, 2).toLowerCase()).find(tag => Object.hasOwn(protocol.texts, tag));
    const languages = preferred ? [preferred] : Object.keys(protocol.texts);
    const host = document.createElement("div");
    host.id = "semio-delivery";
    const style = document.createElement("style");
    style.textContent = "#semio-delivery{position:fixed;z-index:2147483647;font:15px/1.4 system-ui,sans-serif;color:#001117}#semio-delivery[hidden]{display:none}#semio-delivery[data-layout=screen]{inset:0;display:flex;align-items:center;justify-content:center;background:#f7f3e3}#semio-delivery[data-layout=corner]{left:12px;bottom:12px}#semio-delivery section{box-sizing:border-box;width:min(26rem,calc(100vw - 24px));padding:16px;border:1px solid currentColor;border-radius:8px;background:#f7f3e3}#semio-delivery h2{margin:0 0 8px;font-size:1.05rem}#semio-delivery p{margin:0 0 8px}#semio-delivery progress{width:100%}#semio-delivery button{font:inherit;margin-right:8px;padding:6px 14px;border:1px solid currentColor;border-radius:6px;background:transparent;color:inherit;cursor:pointer}html.dark #semio-delivery{color:#f7f3e3}html.dark #semio-delivery[data-layout=screen],html.dark #semio-delivery section{background:#001117}";
    const card = document.createElement("section");
    host.append(style, card);
    let mounted = false, failed = false, gpuMissing = false, shown = "";
    const text = (key, values = {}) => languages.map(language => {
      const span = document.createElement("span");
      span.lang = language;
      span.textContent = protocol.texts[language][key].replace(/\{(\w+)\}/g, (_, word) => word === "name" ? name : values[word] ?? "");
      return span;
    }).flatMap((span, index) => index ? [" / ", span] : [span]);
    const element = (tag, key, values) => {
      const node = document.createElement(tag);
      node.append(...text(key, values));
      return node;
    };
    const action = (key, run) => {
      const button = element("button", key);
      button.type = "button";
      button.addEventListener("click", run);
      return button;
    };
    const render = () => {
      const active = [...delivery.downloads.values()].filter(row => row.status === "active");
      const view = failed ? "failed" : gpuMissing ? "gpu" : !mounted ? "boot" : active.length ? "loading" : "idle";
      host.hidden = view === "idle";
      host.dataset.state = view;
      host.dataset.layout = view === "loading" || (view === "failed" && mounted) ? "corner" : "screen";
      if (view === "failed" || view === "gpu") {
        if (shown === view) return;
        card.setAttribute("role", "alert");
        card.removeAttribute("aria-live");
        const buttons = [action("retry", () => window.location.reload())];
        if (view === "gpu") buttons.push(action("proceed", () => { gpuMissing = false; render(); }));
        card.replaceChildren(element("h2", view + "Title"), element("p", view), ...buttons);
      } else if (view !== "idle") {
        if (shown !== "boot" && shown !== "loading") {
          card.setAttribute("role", "status");
          card.setAttribute("aria-live", "polite");
          const bar = document.createElement("progress");
          card.replaceChildren(element("h2", "loading"), bar, document.createElement("p"));
        }
        const bar = card.querySelector("progress"), line = card.querySelector("p");
        const all = [...delivery.downloads.values()].filter(row => row.status !== "failed");
        const total = all.reduce((sum, row) => sum + row.total, 0), loaded = all.reduce((sum, row) => sum + row.loaded, 0);
        bar.setAttribute("aria-label", text("loading").map(part => typeof part === "string" ? part : part.textContent).join(""));
        if (active.length && !active.some(row => row.loaded === null)) {
          bar.max = total;
          bar.value = loaded;
          line.replaceChildren(...text("progress", { loaded: Math.round(loaded / 1e6), total: Math.round(total / 1e6) }));
        } else {
          bar.removeAttribute("value");
          line.replaceChildren();
        }
      } else {
        card.removeAttribute("role");
        card.removeAttribute("aria-live");
        card.replaceChildren();
      }
      shown = view;
    };
    delivery.subscribe(row => {
      if (row.status === "failed") failed = true;
      render();
    });
    const failure = () => { failed = true; render(); };
    window.addEventListener("error", event => { if (event.target?.tagName === "SCRIPT" || event.target?.tagName === "LINK") failure(); }, true);
    window.addEventListener("vite:preloadError", failure);
    const start = () => {
      document.documentElement.append(host);
      const root = document.getElementById("root");
      const settle = () => {
        if (!mounted && root?.firstElementChild) {
          mounted = true;
          render();
        }
      };
      if (root) new window.MutationObserver(settle).observe(root, { childList: true });
      settle();
      render();
    };
    if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", start, { once: true });
    else start();
    Promise.resolve(window.navigator.gpu?.requestAdapter()).then(adapter => !adapter, () => true).then(missing => {
      gpuMissing = missing;
      render();
    });
  }
}
semioModuleDelivery(globalThis,{"files":{"assets/flow_core_bg-CE86ajxl.wasm":{"bytes":28726897,"sha256":"f44d4dae1ded248675b66b5918e970d827fce5ca60fedee9839c6a3d5948e9c6","parts":[{"path":"assets/flow_core_bg-CE86ajxl.wasm","bytes":28726897}]},"assets/framework_editor_bg-BZgeC-7t.wasm":{"bytes":3345652,"sha256":"893fa5ea908724702164104c6b1467b47b7f208f91e319d9c905960026f78f16","parts":[{"path":"assets/framework_editor_bg-BZgeC-7t.wasm","bytes":3345652}]},"assets/framework_os_node_graph_bg-BBcIsoEV.wasm":{"bytes":6740029,"sha256":"a0e12f96a221d330d00fd9db8bbcccfa65b6f9b33f44b55d53b3d772076f5a39","parts":[{"path":"assets/framework_os_node_graph_bg-BBcIsoEV.wasm","bytes":6740029}]},"assets/framework_surface_bg-DZEX72X2.wasm":{"bytes":4392983,"sha256":"f97815ea8c42ea7713bc862325a7e2a938eebea99f248141141f983db49979a7","parts":[{"path":"assets/framework_surface_bg-DZEX72X2.wasm","bytes":4392983}]},"assets/semio_puzzle_bg-nq38uGq2.wasm":{"bytes":94785518,"sha256":"1683f09cd5c4e224c6eb5db17a566900353e9a9dc5c53bf79b2d1fd0828bec71","parts":[{"path":"assets/semio_puzzle_bg-nq38uGq2.wasm","bytes":94785518}]},"renderer-modules/package-assets/by-sha256/2335dc9ee4083b47bcbdf2300cf5a10996b75f77a62a60ad23892543e3de6350.bin":{"bytes":3058536,"sha256":"2335dc9ee4083b47bcbdf2300cf5a10996b75f77a62a60ad23892543e3de6350","parts":[{"path":"renderer-modules/package-assets/by-sha256/2335dc9ee4083b47bcbdf2300cf5a10996b75f77a62a60ad23892543e3de6350.bin","bytes":3058536}]},"🔌️plugin-modules/🧩️puzzle/semio_hub_puzzle_component.core.wasm":{"bytes":245407878,"sha256":"26970f9f83c83127c24249fd9e6cb5ad6a171385c1d636044d69dc4ebe5bb53f","parts":[{"path":"🔌️plugin-modules/🧩️puzzle/semio_hub_puzzle_component.core.part-000.wasm","bytes":95000000},{"path":"🔌️plugin-modules/🧩️puzzle/semio_hub_puzzle_component.core.part-001.wasm","bytes":95000000},{"path":"🔌️plugin-modules/🧩️puzzle/semio_hub_puzzle_component.core.part-002.wasm","bytes":55407878}]},"🔌️plugin-modules/🪞️vendor/🔤️guestslim-typst-fonts.bin":{"bytes":8757072,"sha256":"05c4bbb7d07a3ee0c77274d546a3a4c5942366ccbc82eedad18b4885aa21fc5a","parts":[{"path":"🔌️plugin-modules/🪞️vendor/🔤️guestslim-typst-fonts.bin","bytes":8757072}]}},"name":"Puzzle","protocol":{"cache":"semio-module-delivery","channel":"semio-module-delivery","attempts":3,"texts":{"en":{"loading":"Loading {name}","progress":"{loaded} of {total} MB","failedTitle":"Download failed","failed":"A part of {name} could not be downloaded. Check your connection and try again.","gpuTitle":"WebGPU is not available","gpu":"{name} draws its boards with WebGPU, which this browser does not offer. Use a current Chrome, Edge, Firefox or Safari with WebGPU enabled.","retry":"Try again","proceed":"Continue anyway"},"de":{"loading":"{name} wird geladen","progress":"{loaded} von {total} MB","failedTitle":"Herunterladen fehlgeschlagen","failed":"Ein Teil von {name} konnte nicht heruntergeladen werden. Prüfen Sie die Verbindung und versuchen Sie es erneut.","gpuTitle":"WebGPU ist nicht verfügbar","gpu":"{name} zeichnet seine Flächen mit WebGPU, das dieser Browser nicht anbietet. Verwenden Sie ein aktuelles Chrome, Edge, Firefox oder Safari mit aktiviertem WebGPU.","retry":"Erneut versuchen","proceed":"Trotzdem fortfahren"}}}});
