import { bindCompat, bindNative } from './binding.js';
import { Residency } from './residency.js';

async function joinResources(first, second) {
  const [a, b] = await Promise.allSettled([first, second]);
  if (a.status === 'rejected') throw a.reason;
  if (b.status === 'rejected') throw b.reason;
  return [a.value, b.value];
}

function streamable(response) {
  if (!response.body) return false;
  const type = response.headers.get('content-type');
  return typeof type === 'string' && type.split(';', 1)[0].trim().toLowerCase() === 'application/wasm';
}

export class EngineLoader {
  constructor(assets, lane, wasm = globalThis.WebAssembly) {
    this.assets = assets;
    this.lane = lane;
    this.wasm = wasm;
    this.residency = new Residency();
  }

  acquire(kernel, route, trace) {
    return this.residency.acquire(kernel.id, route, async () => {
      const binding = route === 'native'
        ? await this.native(kernel, trace)
        : await this.compat(kernel, trace);
      trace.mark('resources-ready', route);
      return binding;
    }, trace);
  }

  async native(kernel, trace) {
    const calibration = this.assets.calibration(kernel, trace);
    const code = this.module(kernel, trace);
    const [module, table] = await joinResources(code, calibration);
    const instance = await trace.measure('instantiate', () => this.wasm.instantiate(module, {}), kernel.entry);
    return bindNative(kernel, instance, table);
  }

  module(kernel, trace) {
    const streaming = typeof this.wasm?.compileStreaming === 'function' && typeof TransformStream === 'function';
    if (!streaming) {
      return this.assets.binary(kernel, trace).then(bytes =>
        this.lane.submit(kernel.id, () =>
          trace.measure('compile', () => this.wasm.compile(bytes), kernel.native.url),
        trace)
      );
    }
    return this.streamingModule(kernel, trace);
  }

  async streamingModule(kernel, trace) {
    const response = await this.assets.binaryResponse(kernel, trace);
    return this.lane.submit(kernel.id, () =>
      trace.measure('compile', () => this.compileResponse(kernel, response), kernel.native.url),
    trace);
  }

  async compileResponse(kernel, response) {
    if (streamable(response)) {
      let received = 0;
      const counted = response.body.pipeThrough(new TransformStream({
        transform(chunk, controller) {
          received += chunk.byteLength;
          controller.enqueue(chunk);
        }
      }));
      const module = await this.wasm.compileStreaming(new Response(counted, {
        status: response.status,
        statusText: response.statusText,
        headers: response.headers
      }));
      this.assets.verifyBinary(kernel, received);
      return module;
    }
    const bytes = await response.arrayBuffer();
    this.assets.verifyBinary(kernel, bytes.byteLength);
    return this.wasm.compile(bytes);
  }

  async compat(kernel, trace) {
    const [fold, table] = await joinResources(
      this.assets.compatible(kernel, trace),
      this.assets.calibration(kernel, trace)
    );
    return bindCompat(kernel, fold, table);
  }
}
