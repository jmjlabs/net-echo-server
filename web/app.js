(function () {
  const badge = document.getElementById("wasmStatus");
  const term = document.getElementById("terminalOut");
  const lastStatus = document.getElementById("lastStatus");
  const protocolEl = document.getElementById("protocol");
  const encodingEl = document.getElementById("encoding");
  const maxBytesEl = document.getElementById("maxBytes");
  const burstEl = document.getElementById("burstMode");
  const payloadEl = document.getElementById("payload");
  const sendBtn = document.getElementById("sendBtn");

  const presets = {
    "tcp-utf8": { protocol: "TCP", encoding: "utf8", max: 0, burst: "false", payload: "hello from @jmjlabs net-echo-server" },
    "tcp-hex": { protocol: "TCP", encoding: "hex", max: 0, burst: "false", payload: "00 ff 10 20 de ad be ef" },
    "tcp-cap": { protocol: "TCP", encoding: "utf8", max: 10, burst: "false", payload: "0123456789ABCDEF-TRUNCATED-TAIL" },
    "udp": { protocol: "UDP", encoding: "utf8", max: 0, burst: "false", payload: "udp-rfc862-datagram-frame" },
    "burst": { protocol: "TCP", encoding: "utf8", max: 0, burst: "true", payload: "connection-flood-probe" }
  };

  document.querySelectorAll("[data-preset]").forEach((btn) => {
    btn.addEventListener("click", () => {
      const p = presets[btn.dataset.preset];
      if (!p) return;
      protocolEl.value = p.protocol;
      encodingEl.value = p.encoding;
      maxBytesEl.value = String(p.max);
      burstEl.value = p.burst;
      payloadEl.value = p.payload;
      runFrame();
    });
  });

  function runFrame() {
    if (typeof window.jmjDemoDispatch !== "function") {
      term.textContent = "Go WASM runtime is still initializing...";
      return;
    }
    const req = {
      protocol: protocolEl.value,
      encoding: encodingEl.value,
      payload: payloadEl.value,
      max_session_bytes: parseInt(maxBytesEl.value || "0", 10),
      simulate_burst: burstEl.value === "true"
    };
    const raw = window.jmjDemoDispatch(JSON.stringify(req));
    const res = JSON.parse(raw);

    if (res.error) {
      lastStatus.textContent = "Error";
      term.textContent = "ERROR: " + res.error;
      return;
    }

    lastStatus.textContent = res.accepted ? (res.protocol + " Echo OK") : "Rejected (MaxConns)";
    term.textContent =
      res.wire_trace +
      "\n\n--- Decoded Echo Output ---\n" +
      "UTF-8 : " + res.echoed_utf8 + "\n" +
      "HEX   : " + (res.echoed_hex || "(empty)") + "\n" +
      "BYTES : " + res.echoed_bytes + " / " + res.sent_bytes;

    if (res.metrics) {
      document.getElementById("mTotalTCP").textContent = res.metrics.TotalTCPConns;
      document.getElementById("mRejected").textContent = res.metrics.RejectedTCPConns;
      document.getElementById("mTCPBytes").textContent = res.metrics.TCPBytesEchoed;
      document.getElementById("mUDPPkts").textContent = res.metrics.UDPPacketsEchoed;
    }
  }

  sendBtn.addEventListener("click", runFrame);

  async function bootWasm() {
    try {
      const go = new Go();
      const result = await WebAssembly.instantiateStreaming(fetch("./demo.wasm"), go.importObject);
      go.run(result.instance);
      badge.textContent = "Go 1.27 WASM Active";
      badge.classList.add("ready");
      runFrame();
    } catch (err) {
      badge.textContent = "WASM Load Failed";
      term.textContent = "Unable to load demo.wasm: " + err.message + "\nRun 'make build-pages' and serve ./dist over HTTP.";
    }
  }

  bootWasm();
})();
