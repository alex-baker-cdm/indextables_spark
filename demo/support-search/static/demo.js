const get = (id) => document.getElementById(id);
const stepLabels = {
  reference: "Reference", "export-east": "Export east", "export-west": "Export west",
  "index-east": "Index east", "index-west": "Index west", parity: "Parity gate",
};

function element(tag, content, className) {
  const node = document.createElement(tag);
  if (content !== undefined) node.textContent = content;
  if (className) node.className = className;
  return node;
}

async function api(path, options) {
  const response = await fetch(path, options);
  const data = await response.json();
  if (!response.ok) throw new Error(data.message);
  return data;
}

function parityTable(parity) {
  const wrapper = element("div", undefined, "table-wrap");
  const table = element("table");
  table.append(element("caption", "Parity for “delayed shipment” in east"));
  const header = table.createTHead().insertRow();
  for (const label of ["Check", "Reference", "IndexTables"]) {
    const cell = element("th", label);
    cell.scope = "col";
    header.append(cell);
  }
  const body = table.createTBody();
  const rows = [
    ["Count", parity.reference_counts.east ?? 0, parity.index_counts.east ?? 0],
    ["Case IDs", parity.reference_ids.join(", ") || "None", parity.index_ids.join(", ") || "None"],
    ["Needle", parity.reference_ids.includes(parity.needle) ? "Found" : "Not found",
      parity.index_ids.includes(parity.needle) ? "Found" : "Not found"],
  ];
  for (const [label, reference, index] of rows) {
    const row = body.insertRow();
    const heading = element("th", label);
    heading.scope = "row";
    row.append(heading, element("td", reference), element("td", index));
  }
  wrapper.append(table);
  return wrapper;
}

let priorRuns = "";
let activeBatch = false;
let submitting = false;
function updateDropButton() {
  get("drop-button").disabled = activeBatch || submitting;
  const message = activeBatch
    ? "A batch is in progress. You can add another when it finishes." : "";
  if (get("batch-availability").textContent !== message) get("batch-availability").textContent = message;
}

async function refresh() {
  try {
    const { runs, active } = await api("/api/runs");
    activeBatch = active;
    updateDropButton();
    const snapshot = JSON.stringify(runs);
    if (snapshot === priorRuns) return;
    priorRuns = snapshot;
    get("run-summary").textContent = runs.length
      ? `Latest batch ${runs[0].batch_id}: ${runs[0].status}.`
      : "No batches yet.";
    get("runs").replaceChildren(...runs.map((run) => {
      const card = element("article", undefined, "run");
      card.append(element("h3", `${run.batch_id} · ${run.status}`));
      const steps = element("ul", undefined, "steps");
      for (const step of run.steps) steps.append(element("li", `${stepLabels[step.step]}: ${step.status}`));
      card.append(steps);
      if (run.sessions.length) {
        const sessions = element("ul");
        for (const session of run.sessions) {
          const item = element("li");
          const link = element("a", `Open ${session.region} Devin session`);
          link.href = session.url;
          item.append(link, ` · ${session.status}`);
          sessions.append(item);
        }
        card.append(sessions);
      }
      if (run.parity) card.append(parityTable(run.parity));
      if (run.status === "withheld") card.append(element("p", "The results did not match. This batch isn't searchable."));
      if (run.status === "could not complete") card.append(element("p", "Drop a new batch to try again."));
      return card;
    }));
  } catch {
    priorRuns = "";
    get("run-summary").textContent = "The run ledger is unavailable. We’ll try again.";
  }
}

get("drop").addEventListener("submit", async (event) => {
  event.preventDefault();
  if (activeBatch || submitting) return;
  submitting = true;
  updateDropButton();
  get("drop").setAttribute("aria-busy", "true");
  get("notice").textContent = "Adding your batch…";
  try {
    const { batch } = await api("/api/batches", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ seed: get("seed").valueAsNumber }),
    });
    activeBatch = true;
    get("notice").textContent = `Batch ${batch} landed. Watch its progress in the ledger.`;
    refresh();
  } catch (failure) {
    get("notice").textContent = failure.message || "We couldn’t add your batch. Try again.";
    refresh();
  } finally {
    submitting = false;
    updateDropButton();
    get("drop").removeAttribute("aria-busy");
  }
});

get("search").addEventListener("submit", async (event) => {
  event.preventDefault();
  get("search-summary").textContent = "Searching…";
  get("results").replaceChildren();
  try {
    const { rows, batch } = await api(`/api/search?q=${encodeURIComponent(get("query").value)}`);
    get("search-summary").textContent = batch
      ? `${rows.length} matching cases in published batch ${batch}.`
      : "No published batch yet. Add a batch and wait for parity.";
    get("results").replaceChildren(...rows.map((row) =>
      element("li", `${row.case_id} · ${row.region} · ${row.category} — ${row.description}`)
    ));
  } catch (failure) {
    get("search-summary").textContent = failure.message || "We couldn’t search published cases. Try again.";
  }
});

async function poll() {
  await refresh();
  setTimeout(poll, 1000);
}
poll();
