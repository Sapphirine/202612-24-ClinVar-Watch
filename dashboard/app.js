/* ClinVar Watch dashboard. Plain JavaScript and D3; reads data/*.json written by
   jobs/15_export.py, and asks dashboard/serve.py for any other variant. */
(function () {
  "use strict";

  // ---- small helpers -------------------------------------------------------------
  const num = d3.format(",");
  const pct1 = d3.format(".1%");
  const pct0 = d3.format(".0%");
  const $ = (id) => document.getElementById(id);
  const css = (name) => getComputedStyle(document.documentElement).getPropertyValue(name).trim();

  function el(tag, attrs, ...children) {
    const node = document.createElement(tag);
    for (const [k, v] of Object.entries(attrs || {})) {
      if (v == null || v === false) continue;
      if (k === "class") node.className = v;
      else if (k === "style") node.style.cssText = v;
      else if (k.startsWith("on")) node.addEventListener(k.slice(2), v);
      else node.setAttribute(k, v);
    }
    for (const c of children.flat(3)) {
      if (c == null || c === false) continue;
      node.append(c.nodeType ? c : document.createTextNode(String(c)));
    }
    return node;
  }

  const GROUP = { "P": "P", "LP": "LP", "P/LP": "LP", "VUS": "VUS", "LB": "LB", "B/LB": "LB", "B": "B",
                  "Conflicting": "conf", "Other": "none" };
  const PLAIN = { "P": "Pathogenic", "LP": "Likely pathogenic", "P/LP": "Pathogenic or likely pathogenic",
                  "VUS": "Uncertain significance", "LB": "Likely benign", "B/LB": "Benign or likely benign",
                  "B": "Benign", "Conflicting": "Labs conflict", "Other": "No single label" };
  const COLOR = { P: "var(--c-P)", LP: "var(--c-LP)", VUS: "var(--c-VUS)", LB: "var(--c-LB)", B: "var(--c-B)",
                  conf: "url(#conflict)", none: "var(--c-none)" };
  const CONFLICT_KEY = "linear-gradient(135deg, var(--c-LP) 50%, var(--c-LB) 50%)";

  // The five labels in their order, with the care-changing line drawn between the second and the
  // third. The steps a label covers are filled; "P/LP" and "B/LB" cover two.
  const STEPS = ["P", "LP", "VUS", "LB", "B"];
  const COVERS = { "P": ["P"], "LP": ["LP"], "P/LP": ["P", "LP"], "VUS": ["VUS"], "LB": ["LB"], "B/LB": ["LB", "B"], "B": ["B"] };
  function scale(category) {
    const on = COVERS[category] || [];
    const node = el("span", { class: "scale" + (category === "Conflicting" ? " conflict" : ""), "aria-hidden": "true" });
    STEPS.forEach((s, i) => {
      if (i === 2) node.append(el("b"));
      node.append(el("i", { class: on.includes(s) ? s : null }));
    });
    return node;
  }
  function label(category, text) {
    const words = text || PLAIN[category] || category;
    return el("span", { class: words.length > 30 ? "label long" : "label" }, scale(category), el("span", {}, words));
  }

  // Labs of one variant by side, with the line where it falls among them.
  function split(r) {
    const bar = el("span", { class: "split", role: "img",
      "aria-label": `${r.n_path || 0} disease-causing side, ${r.n_vus || 0} uncertain, ${r.n_benign || 0} harmless side` });
    const seg = (k, c) => (r[k] ? el("i", { style: `flex:${r[k]} 1 0;background:${c}` }) : null);
    if ((r.n_path || 0) + (r.n_vus || 0) + (r.n_benign || 0)) {
      bar.append(...[seg("n_path", "var(--c-P)"), el("b"), seg("n_vus", "var(--c-VUS)"), seg("n_benign", "var(--c-B)")].filter(Boolean));
    }
    return bar;
  }
  const labsCell = (r) => el("span", { class: "labs" }, el("span", { class: "n" }, num(r.n_labs || 0)), split(r));

  // A variant's name in ClinVar is "transcript(gene):change (protein change)". People read the change;
  // the transcript is reference detail, so the parts are set apart.
  const NAME = /^(N[CGMR]_\d+(?:\.\d+)?)(?:\([^)]+\))?:(\S+)(?:\s+\((p\.[^)]+)\))?$/;
  const variantName = (r) => r.name || r.variant_name || `Variation ${r.variation_id}`;
  function nameParts(r) {
    const full = variantName(r), m = NAME.exec(full);
    return m ? { full, transcript: m[1], change: m[2], protein: m[3] || "" } : { full, transcript: "", change: full, protein: "" };
  }
  const short = (s, n) => (s.length > n ? s.slice(0, n - 1) + "…" : s);
  // A name cut to the room it has in a chart, measured in the chart's own type.
  const ruler = document.createElement("canvas").getContext("2d");
  function textWidth(s) {
    ruler.font = `12.5px ${css("--sans")}`;
    return ruler.measureText(s).width;
  }
  function fitted(s, px) {
    if (textWidth(s) <= px) return s;
    let n = s.length;
    while (n > 1 && ruler.measureText(s.slice(0, n) + "…").width > px) n--;
    return s.slice(0, n).trimEnd() + "…";
  }
  function variantCell(r) {
    const p = nameParts(r);
    return [el("b", { class: "gene" }, r.gene || "no gene"),
            el("span", { class: "hgvs", title: p.full }, short(p.change, 46)),
            p.protein || p.transcript ? el("span", { class: "also" },
              p.protein ? el("span", { class: "p" }, p.protein) : null,
              p.transcript ? el("span", { class: "tx" }, p.transcript) : null) : null];
  }

  const tip = {
    node: $("tip"),
    show(evt, ...content) {
      this.node.replaceChildren(...content.flat().filter(Boolean));
      this.node.hidden = false;
      const pad = 14, w = this.node.offsetWidth, h = this.node.offsetHeight;
      let x = evt.clientX + pad, y = evt.clientY + pad;
      if (x + w > innerWidth - 8) x = evt.clientX - w - pad;
      if (y + h > innerHeight - 8) y = evt.clientY - h - pad;
      this.node.style.left = Math.max(8, x) + "px";
      this.node.style.top = Math.max(8, y) + "px";
    },
    hide() { this.node.hidden = true; },
  };
  const tipRow = (color, name, value, cls) =>
    el("div", { class: "row" }, color ? el("i", { class: cls == null ? "line" : cls, style: `background:${color}` }) : null,
       el("b", {}, value), el("span", { class: "t" }, name));

  // A table. opts.page shows that many rows first, with a control for the rest; opts.pick makes a
  // row open its variant.
  let PICKED = null;
  function table(node, columns, rows, opts = {}) {
    const step = opts.page || rows.length;
    let shown = 0;
    const head = el("thead", {}, el("tr", {}, columns.map((c) => el("th", { class: c.cls || (c.num ? "num" : null), scope: "col" }, c.head))));
    const body = el("tbody"), foot = el("tfoot");
    const row = (r) => {
      const tr = el("tr", {}, columns.map((c) => el("td", { class: c.cls || (c.num ? "num" : null) }, c.cell(r))));
      if (opts.pick) {
        tr.className = "pick";
        tr.tabIndex = 0;
        tr.dataset.vid = r.variation_id;
        if (String(r.variation_id) === PICKED) tr.setAttribute("aria-current", "true");
        tr.addEventListener("click", () => opts.pick(r));
        tr.addEventListener("keydown", (e) => { if (e.key === "Enter") opts.pick(r); });
      }
      return tr;
    };
    const more = (n) => {
      body.append(...rows.slice(shown, shown + n).map(row));
      shown = Math.min(rows.length, shown + n);
      foot.replaceChildren();
      const left = rows.length - shown;
      if (left > 0) {
        foot.append(el("tr", {}, el("td", { colspan: columns.length },
          el("button", { type: "button", class: "more", onclick: () => more(step) }, `Show ${num(Math.min(step, left))} more`),
          left > step ? el("button", { type: "button", class: "more", onclick: () => more(left) }, `Show all ${num(rows.length)}`) : null,
          el("span", { class: "hint" }, `${num(shown)} of ${num(rows.length)} shown`))));
      }
    };
    more(step);
    node.replaceChildren(head, body, foot);
    if (!rows.length && opts.empty) node.replaceChildren(el("caption", { class: "empty" }, opts.empty));
  }

  function numbers(figure, columns, rows) {
    const wrap = figure.querySelector(".numbers .table-wrap");
    if (!wrap) return;
    const t = el("table");
    table(t, columns, rows, { page: 12 });
    wrap.replaceChildren(t);
  }

  function legend(node, items) {
    node.replaceChildren(...items.map((it) =>
      el("span", {}, el("i", { class: it.cls || null, style: `background:${it.color}` }), it.label)));
  }

  // Charts are drawn at the width of their place on the page, so text keeps its size, and drawn
  // again when the window changes width. A chart that needs more room than a narrow window has
  // scrolls sideways inside its own box.
  const plotOf = (fig) => (fig.classList.contains("plot") ? fig : fig.querySelector(".plot"));
  const widthOf = (fig, min, max) => Math.max(min, Math.min(max, Math.floor(plotOf(fig).clientWidth) || max));
  function svgIn(fig, width, height) {
    const holder = plotOf(fig);
    holder.replaceChildren();
    return d3.select(holder).append("svg").attr("viewBox", `0 0 ${width} ${height}`)
      .attr("width", width).attr("height", height).attr("role", "img");
  }
  const CHARTS = [];
  const chart = (draw) => { CHARTS.push(draw); draw(); };

  const monthDate = (m) => new Date(+m.slice(0, 4), +m.slice(5, 7) - 1, 1);
  const fetchJson = (url) => fetch(url).then((r) => { if (!r.ok) throw new Error(r.status); return r.json(); });

  // ---- the care-changing line over time -------------------------------------------------
  function careLine(releases) {
    const fig = $("care-line");
    const W = widthOf(fig, 660, 1344), H = 300, m = { l: 46, r: 22, t: 16, b: 30 };
    const rows = releases.filter((r) => r.seq > 0);
    const real = rows.filter((r) => !r.layout_change);
    const top = d3.max(real, (r) => Math.max(r.variant_to_path, r.variant_from_path)) || 1;
    const x = d3.scaleTime().domain([monthDate(rows[0].month), d3.timeMonth.offset(monthDate(rows[rows.length - 1].month), 1)])
      .range([m.l, W - m.r]);
    const y = d3.scaleLinear().domain([-top, top]).nice(6).range([H - m.b, m.t]);
    const slot = (W - m.l - m.r) / rows.length, bw = Math.max(1.5, slot - (slot > 5 ? 2 : 1));
    const svg = svgIn(fig, W, H).attr("aria-label", "Variants that crossed the care-changing line in each monthly copy");
    const ticks = y.ticks(6);
    svg.append("g").attr("class", "grid").selectAll("line").data(ticks.filter((t) => t !== 0)).join("line")
      .attr("x1", m.l).attr("x2", W - m.r).attr("y1", y).attr("y2", y);
    svg.append("g").selectAll("text").data(ticks).join("text").attr("x", m.l - 8).attr("y", y).attr("dy", "0.32em")
      .attr("text-anchor", "end").text((t) => num(Math.abs(t)));
    svg.append("g").attr("class", "axis").attr("transform", `translate(0,${H - m.b})`)
      .call(d3.axisBottom(x).ticks(d3.timeYear.every(W < 900 ? 2 : 1)).tickFormat(d3.timeFormat("%Y")).tickSize(4))
      .call((g) => g.select(".domain").remove());
    const bar = (key, color, up) => svg.append("g").selectAll("path").data(real).join("path")
      .attr("fill", color).attr("d", (r) => {
        const x0 = x(monthDate(r.month)) + 1, v = r[key];
        if (!v) return null;
        const y0 = y(0) + (up ? -1 : 1), y1 = y(up ? v : -v), rad = Math.min(2, bw / 2, Math.abs(y1 - y0));
        return up
          ? `M${x0},${y0}V${y1 + rad}q0,${-rad} ${rad},${-rad}h${bw - 2 * rad}q${rad},0 ${rad},${rad}V${y0}Z`
          : `M${x0},${y0}V${y1 - rad}q0,${rad} ${rad},${rad}h${bw - 2 * rad}q${rad},0 ${rad},${-rad}V${y0}Z`;
      });
    bar("variant_to_path", css("--toward"), true);
    bar("variant_from_path", css("--away"), false);
    svg.append("line").attr("x1", m.l).attr("x2", W - m.r).attr("y1", y(0)).attr("y2", y(0))
      .attr("stroke", css("--ink")).attr("stroke-width", 1.5);
    svg.append("text").attr("class", "value").attr("x", m.l + 8).attr("y", m.t + 4).attr("dy", "0.7em")
      .text("Moved to the disease-causing side");
    svg.append("text").attr("class", "value").attr("x", m.l + 8).attr("y", H - m.b - 8)
      .text("Moved away from it");
    rows.filter((r) => r.layout_change).forEach((r) => {
      const cx = x(monthDate(r.month)) + bw / 2 + 1;
      svg.append("line").attr("x1", cx).attr("x2", cx).attr("y1", m.t).attr("y2", H - m.b).attr("stroke", css("--axis"));
      const left = cx > W - 220;
      svg.append("text").attr("x", cx + (left ? -6 : 6)).attr("y", m.t + 22).attr("dy", "0.7em")
        .attr("text-anchor", left ? "end" : "start").text("the source files switch layout");
    });
    legend($("care-line-legend"), [
      { color: css("--toward"), label: "to the disease-causing side" },
      { color: css("--away"), label: "away from the disease-causing side" }]);
    const total = d3.sum(real, (r) => r.variant_crossings);
    $("care-line-note").textContent =
      `${num(total)} crossings in ${num(real.length)} copies. Each bar is one monthly copy compared with the copy before. ` +
      `The January 2020 copy is left out: there the source files switch from one record per variant and disease to one record per variant, which is not a change of label.`;
    const cross = svg.append("line").attr("y1", m.t).attr("y2", H - m.b).attr("stroke", css("--ink-2")).attr("opacity", 0);
    const bis = d3.bisector((r) => monthDate(r.month)).right;
    svg.append("rect").attr("x", m.l).attr("y", m.t).attr("width", W - m.l - m.r).attr("height", H - m.b - m.t)
      .attr("fill", "transparent")
      .on("pointermove", (evt) => {
        const [px] = d3.pointer(evt);
        const r = rows[Math.max(0, Math.min(rows.length - 1, bis(rows, x.invert(px)) - 1))];
        cross.attr("x1", x(monthDate(r.month)) + bw / 2 + 1).attr("x2", x(monthDate(r.month)) + bw / 2 + 1).attr("opacity", 1);
        tip.show(evt, el("div", {}, el("b", {}, r.month), r.layout_change ? " (file layout switched, not counted)" : ""),
          tipRow(css("--toward"), "to the disease-causing side", num(r.variant_to_path), ""),
          tipRow(css("--away"), "away from it", num(r.variant_from_path), ""),
          tipRow(null, "variants in the copy", num(r.n_variants)));
      })
      .on("pointerleave", () => { cross.attr("opacity", 0); tip.hide(); });
    numbers(fig, [
      { head: "Copy", cell: (r) => r.month },
      { head: "To the disease-causing side", num: true, cell: (r) => num(r.variant_to_path) },
      { head: "Away from it", num: true, cell: (r) => num(r.variant_from_path) },
      { head: "Variants in the copy", num: true, cell: (r) => num(r.n_variants) },
      { head: "Note", cell: (r) => (r.layout_change ? "file layout switched, not counted" : "") }], rows.slice().reverse());
  }

  // ---- the newest copy ----------------------------------------------------------------
  function newest(latest) {
    const r = latest.release, p = latest.previous;
    $("stamp").textContent =
      `Newest copy: ${r.month} (stamped ${r.release_date} by NCBI). ${num(r.n_variants)} variants, ` +
      `${num(r.n_submissions)} lab submissions.`;
    $("newest-say").textContent =
      `The ${r.month} copy, compared with the ${p.month} copy before it. A lab submission is one lab's own ` +
      `report on one variant; ClinVar combines the submissions into one label per variant.`;
    const grew = r.n_variants - p.n_variants;
    const across = (n) => [el("b", {}, num(n)), " across the line"];
    const lines = [
      ["Variants in the archive", r.n_variants, `${grew >= 0 ? "+" : "−"}${num(Math.abs(grew))} since the ${p.month} copy`],
      ["New lab submissions", r.submissions_new],
      ["Submissions withdrawn", r.submissions_removed],
      ["Labs that changed their own label", r.submissions_changed, across(r.submission_crossings)],
      ["ClinVar labels that changed", r.variant_label_changes, across(r.variant_crossings)]];
    $("newest-figures").replaceChildren(...lines.map(([k, v, extra]) =>
      el("div", {}, el("dt", {}, k), el("dd", { class: "n" }, num(v)), el("dd", { class: "x" }, extra || null))));
    const lb = latest.lookback;
    $("lookback-say").textContent = lb.crossed_and_were_scored
      ? `Did the watch list see them coming? Of the ${num(lb.crossed_and_were_scored)} variants that crossed, ` +
        `${num(lb.in_top_10000)} were among the 10,000 highest scores one copy earlier, out of ` +
        `${num(lb.scored_in_release_before)} variants scored. Picking 10,000 at random would ` +
        (lb.expected_by_chance_top_10000 < 0.5 ? "usually catch none." : `catch about ${num(Math.round(lb.expected_by_chance_top_10000))}.`)
      : "No variant crossed the line in this copy.";
    table($("crossings"), [
      { head: "Variant", cls: "v", cell: variantCell },
      { head: "Label before", cell: (c) => label(c.prev_category, c.prev_classification) },
      { head: "Label now", cell: (c) => label(c.category, c.classification) },
      { head: "Labs", cell: labsCell },
      { head: "Rank one copy earlier", cls: "num was",
        cell: (c) => (c.prev_rank ? num(c.prev_rank) : "not scored") }],
      latest.crossings, { page: 12, pick: (c) => openVariant(c.variation_id), empty: "No variant crossed the line in this copy." });
  }

  // ---- watch list ---------------------------------------------------------------------
  // Does the project's server answer? Without it (a static host) the page reads the look-ups
  // that jobs/20_public_copy.py saved beside it.
  const server = fetchJson("api/status").then(() => true, () => false);
  const watchColumns = [
    { head: "Rank", num: true, cell: (r) => (r.rank ? num(r.rank) : "") },
    { head: "Variant", cls: "v", cell: variantCell },
    { head: "ClinVar label now", cell: (r) => label(r.category, r.classification) },
    { head: "Score", num: true, cell: (r) => (r.score == null ? "" : r.score.toFixed(3)) },
    { head: "Labs", cell: labsCell },
    { head: "What pushes the score up most", cls: "why", cell: (r) => {
        const top = (r.reasons || [])[0];
        return top ? [top.plain, el("span", { class: "val" }, +top.value.toFixed(2))] : "";
      } },
    { head: "Rank one copy earlier", cls: "num was", cell: (r) => (r.prev_rank ? num(r.prev_rank) : "new") }];

  function watchlist(watch) {
    $("watch-say").textContent =
      `Every variant in the newest copy whose label sits on one side of the line gets a score between 0 and 1: ` +
      `the model's estimate that ClinVar's label will be on the other side within 12 months. ` +
      `${num(watch.scored)} variants are scored; the ${num(watch.rows.length)} highest are listed. Select a row to see every lab's history.`;
    const draw = (rows) => table($("watchlist"), watchColumns, rows,
      { page: 25, pick: (r) => openVariant(r.variation_id), empty: "No variant matches." });
    draw(watch.rows);
    const listed = (q) => watch.rows.filter((r) => (r.gene || "").startsWith(q) ||
      (q.length >= 4 && (r.name || "").toUpperCase().includes(q)));
    let timer, asked = 0;
    $("watch-gene").addEventListener("input", (e) => {
      clearTimeout(timer);
      const q = e.target.value.trim().toUpperCase();
      const mine = ++asked;                     // an answer that arrives after a newer question is dropped
      const show = (rows, hint) => { if (mine !== asked) return; $("watch-hint").textContent = hint; draw(rows); };
      timer = setTimeout(() => {
        if (!q) return show(watch.rows, "");
        const top = (rows) => `${rows.length} highest-ranked variants of ${q}`;
        // In turn: the server, the rows saved with the page for this gene, the listed variants.
        server.then((up) => (up ? fetchJson(`api/search?q=${encodeURIComponent(q)}`) : Promise.reject()))
          .then((res) => show(res.rows, `${top(res.rows)}, found in ${res.lookup_ms} ms`))
          .catch(() => (/^[A-Z0-9][A-Z0-9._-]*$/.test(q) ? fetchJson(`data/genes/${q}.json`) : Promise.reject())
            .then((res) => show(res.rows, `${top(res.rows)}, saved with this page`)))
          .catch(() => show(listed(q), `within the ${num(watch.rows.length)} listed variants`));
      }, 220);
    });
  }

  // ---- one variant --------------------------------------------------------------------
  let RELEASES = [], SHOWN = null;
  function openVariant(id, fromAddress) {
    PICKED = String(id);
    document.querySelectorAll("tr[data-vid]").forEach((tr) => {
      if (tr.dataset.vid === PICKED) tr.setAttribute("aria-current", "true"); else tr.removeAttribute("aria-current");
    });
    const sec = $("variant");
    // A variant named in the address is shown at once, after the page has taken its final height.
    const show = () => sec.scrollIntoView({ block: "start", behavior: fromAddress ? "instant" : "auto" });
    const done = (d) => {
      sec.hidden = false;
      drawVariant(d);
      if (fromAddress) requestAnimationFrame(() => requestAnimationFrame(show)); else show();
    };
    fetchJson(`api/variant/${id}`).then(done)
      .catch(() => fetchJson(`data/variants/${id}.json`).then(done)
        .catch(() => {
          SHOWN = null;
          sec.hidden = false;
          $("variant-title").textContent = `Variation ${id}`;
          $("variant-id").replaceChildren();
          $("variant-say").textContent = "This variant is not among those saved with this page. The project's " +
            "server (bin/run dashboard/serve.py) looks up any variant in ClinVar.";
          $("tracks").replaceChildren();
        }));
  }

  function drawVariant(d) {
    SHOWN = d;
    const p = nameParts(d);
    $("variant-title").replaceChildren(...[d.gene ? `${d.gene} ` : null,
      el("span", { class: "hgvs" }, p.change), p.protein ? " " : null,
      p.protein ? el("span", { class: "hgvs p" }, `(${p.protein})`) : null].filter(Boolean));
    $("variant-id").replaceChildren(...[
      p.transcript ? el("span", {}, "Transcript ", el("span", { class: "hgvs" }, p.transcript)) : null,
      el("span", {}, "Variation ID ", el("span", { class: "hgvs" }, d.variation_id)),
      el("a", { href: `https://www.ncbi.nlm.nih.gov/clinvar/variation/${d.variation_id}/`, target: "_blank", rel: "noopener" },
         "Open in ClinVar")].filter(Boolean));
    $("variant-say").replaceChildren(
      "ClinVar's label now: ", label(d.category, d.classification),
      `. ${num(d.n_scv || 0)} submissions from ${num(d.n_labs || 0)} labs: ${num(d.n_path || 0)} on the disease-causing side, ` +
      `${num(d.n_vus || 0)} uncertain, ${num(d.n_benign || 0)} on the harmless side. `,
      d.score != null ? `Score ${d.score.toFixed(3)}, rank ${num(d.rank)}.` : "Not scored (its label is on neither side).",
      d.lookup_ms != null ? ` Looked up in ${d.lookup_ms} ms.` : "");

    const reasons = $("variant-reasons");
    reasons.replaceChildren(...(d.reasons || []).map((r) =>
      el("li", {}, el("span", {}, r.plain), el("span", { class: "val" }, +r.value.toFixed(2)))));
    if (!(d.reasons || []).length) {
      reasons.append(el("li", { class: "empty" }, d.rank ? "Reasons are kept for the 5,000 highest scores only." : "No score."));
    }
    const ev = $("variant-evidence");
    ev.replaceChildren(...(d.evidence || []).map((e) => el("li", {},
      el("div", {}, el("b", {}, REASON_NAMES[e.reason] || e.reason)),
      el("div", { class: "meta" }, `${e.submitter}, ${e.month}: ${e.prev_classification} to ${e.classification}`),
      e.quote ? el("blockquote", {}, `“${e.quote}”`) : null)));
    if (!(d.evidence || []).length) ev.append(el("li", { class: "empty" }, "No lab of this variant changed side with a written note, or the note has not been read yet."));
    tracks(d);
  }

  // ClinVar's combined label on top, then one row per lab submission.
  function tracks(d) {
    const MAXROWS = 40;
    const labs = d.labs || [];
    const rows = [{ name: "ClinVar combined label", runs: d.combined || [], head: true }]
      .concat(labs.slice(0, MAXROWS).map((l) => ({ name: l.submitter || l.scv, scv: l.scv, runs: l.runs })));
    const W = widthOf($("tracks"), 560, 900), rowH = 22, m = { t: 26, r: 22, b: 6 };
    // room for the lab names: as wide as the longest, up to two fifths of the chart
    const gutter = Math.ceil(Math.max(150, Math.min(W * 0.4, d3.max(rows, (r) => textWidth(r.name)) + 18)));
    const H = m.t + rows.length * rowH + m.b + 6;
    const firstSeq = d3.min(rows, (r) => d3.min(r.runs, (u) => u.start_seq));
    const lastRel = RELEASES[RELEASES.length - 1];
    const relBySeq = new Map(RELEASES.map((r) => [r.seq, r]));
    const start = monthDate((relBySeq.get(firstSeq) || RELEASES[0]).month);
    const end = d3.timeMonth.offset(monthDate(lastRel.month), 1);
    const x = d3.scaleTime().domain([start, end]).range([gutter, W - m.r]);
    const svg = svgIn($("tracks"), W, H).attr("aria-label", "History of the label, one row per lab submission");
    svg.append("defs").append("pattern").attr("id", "conflict").attr("width", 6).attr("height", 6)
      .attr("patternUnits", "userSpaceOnUse").attr("patternTransform", "rotate(45)")
      .call((p) => { p.append("rect").attr("width", 6).attr("height", 6).attr("fill", css("--c-LB"));
                     p.append("rect").attr("width", 3).attr("height", 6).attr("fill", css("--c-LP")); });
    svg.append("g").attr("class", "axis").attr("transform", `translate(0,${m.t - 6})`)
      .call(d3.axisTop(x).ticks(Math.max(2, Math.min(d3.timeYear.count(start, end) + 1, Math.floor((W - gutter) / 52))))
        .tickFormat(d3.timeFormat("%Y")).tickSize(3))
      .call((g) => g.select(".domain").remove());
    const evBy = d3.group(d.evidence || [], (e) => e.scv);
    rows.forEach((row, i) => {
      const cy = m.t + i * rowH + rowH / 2;
      const g = svg.append("g");
      g.append("line").attr("x1", gutter).attr("x2", W - m.r).attr("y1", cy).attr("y2", cy).attr("stroke", css("--rule"));
      g.append("text").attr("class", row.head ? "value" : "name").attr("x", gutter - 10).attr("y", cy).attr("dy", "0.32em")
        .attr("text-anchor", "end").attr("font-weight", row.head ? 650 : 400).text(fitted(row.name, gutter - 16))
        .append("title").text(row.scv ? `${row.name} (${row.scv})` : row.name);
      row.runs.forEach((u) => {
        const grp = GROUP[u.category] || "none";
        const h = grp === "VUS" ? 5 : grp === "none" ? 2 : 11;
        const x0 = x(monthDate(u.start_month)), x1 = x(d3.timeMonth.offset(monthDate(u.end_month), 1));
        g.append("rect").attr("x", x0 + 1).attr("y", cy - h / 2).attr("width", Math.max(1.5, x1 - x0 - 2)).attr("height", h)
          .attr("rx", 2).attr("fill", COLOR[grp]);
        g.append("rect").attr("x", x0).attr("y", cy - rowH / 2).attr("width", Math.max(3, x1 - x0)).attr("height", rowH)
          .attr("fill", "transparent")
          .on("pointermove", (evt) => tip.show(evt,
            el("div", {}, el("b", {}, u.classification || "no label")),
            el("div", { class: "t" }, `${u.start_month} to ${u.end_month}`),
            u.review_status ? el("div", { class: "t" }, u.review_status) : null,
            u.date_last_evaluated ? el("div", { class: "t" }, `last evaluated ${u.date_last_evaluated}`) : null,
            el("div", { class: "t" }, row.name)))
          .on("pointerleave", () => tip.hide());
      });
      (evBy.get(row.scv) || []).forEach((e) => {
        g.append("circle").attr("cx", x(monthDate(e.month))).attr("cy", cy).attr("r", 4.5).attr("fill", css("--ink"))
          .attr("stroke", css("--paper")).attr("stroke-width", 2)
          .on("pointermove", (evt) => tip.show(evt, el("div", {}, el("b", {}, REASON_NAMES[e.reason] || e.reason)),
            el("div", { class: "t" }, `${e.month}: ${e.prev_classification} to ${e.classification}`),
            e.quote ? el("div", {}, `“${e.quote}”`) : null))
          .on("pointerleave", () => tip.hide());
      });
    });
    legend($("track-legend"), [
      { color: "var(--c-P)", label: "Pathogenic" }, { color: "var(--c-LP)", label: "Likely pathogenic" },
      { color: "var(--c-VUS)", label: "Uncertain (thin bar)", cls: "thin" },
      { color: "var(--c-LB)", label: "Likely benign" }, { color: "var(--c-B)", label: "Benign" },
      { color: CONFLICT_KEY, label: "Labs conflict" },
      { color: "var(--ink)", label: "a lab changed side and wrote why", cls: "dot" }]);
    $("tracks-note").textContent = labs.length > MAXROWS
      ? `Showing the first ${MAXROWS} of ${num(labs.length)} lab submissions.`
      : `${num(labs.length)} lab submissions since ${(relBySeq.get(firstSeq) || RELEASES[0]).month}.`;
  }

  // ---- where labs disagree --------------------------------------------------------------
  function lineChart(fig, rows, series) {
    const W = widthOf(fig, 340, 640), H = 280, m = { l: 44, r: 64, t: 12, b: 28 };
    const x = d3.scaleTime().domain(d3.extent(rows, (r) => monthDate(r.month))).range([m.l, W - m.r]);
    const y = d3.scaleLinear().domain([0, d3.max(rows, (r) => d3.max(series, (s) => r[s.key])) || 1]).nice(5).range([H - m.b, m.t]);
    const svg = svgIn(fig, W, H);
    svg.append("g").attr("class", "grid").selectAll("line").data(y.ticks(5)).join("line")
      .attr("x1", m.l).attr("x2", W - m.r).attr("y1", y).attr("y2", y);
    svg.append("g").selectAll("text").data(y.ticks(5)).join("text").attr("x", m.l - 8).attr("y", y).attr("dy", "0.32em")
      .attr("text-anchor", "end").text((t) => (y.domain()[1] >= 10000 ? d3.format("~s")(t).toUpperCase() : num(t)));
    svg.append("g").attr("class", "axis").attr("transform", `translate(0,${H - m.b})`)
      .call(d3.axisBottom(x).ticks(W < 460 ? 4 : 6).tickFormat(d3.timeFormat("%Y")).tickSize(4)).call((g) => g.select(".domain").remove());
    series.forEach((s) => {
      svg.append("path").datum(rows).attr("fill", "none").attr("stroke", s.color).attr("stroke-width", 2)
        .attr("stroke-linejoin", "round").attr("stroke-linecap", "round")
        .attr("d", d3.line().x((r) => x(monthDate(r.month))).y((r) => y(r[s.key])));
      const lastRow = rows[rows.length - 1];
      svg.append("circle").attr("cx", x(monthDate(lastRow.month))).attr("cy", y(lastRow[s.key])).attr("r", 4)
        .attr("fill", s.color).attr("stroke", css("--paper")).attr("stroke-width", 2);
      svg.append("text").attr("class", "value").attr("x", x(monthDate(lastRow.month)) + 9).attr("y", y(lastRow[s.key]))
        .attr("dy", "0.32em").text(num(lastRow[s.key]));
    });
    const cross = svg.append("line").attr("y1", m.t).attr("y2", H - m.b).attr("stroke", css("--ink-2")).attr("opacity", 0);
    const bis = d3.bisector((r) => monthDate(r.month)).center;
    svg.append("rect").attr("x", m.l).attr("y", m.t).attr("width", W - m.l - m.r).attr("height", H - m.b - m.t)
      .attr("fill", "transparent")
      .on("pointermove", (evt) => {
        const r = rows[bis(rows, x.invert(d3.pointer(evt)[0]))];
        cross.attr("x1", x(monthDate(r.month))).attr("x2", x(monthDate(r.month))).attr("opacity", 1);
        tip.show(evt, el("div", {}, el("b", {}, r.month)), series.map((s) => tipRow(s.color, s.label, num(r[s.key]))));
      })
      .on("pointerleave", () => { cross.attr("opacity", 0); tip.hide(); });
    legend(fig.querySelector(".legend"), series.map((s) => ({ color: s.color, label: s.label, cls: "line" })));
    numbers(fig, [{ head: "Copy", cell: (r) => r.month }].concat(
      series.map((s) => ({ head: s.label, num: true, cell: (r) => num(r[s.key]) }))), rows.slice().reverse());
  }

  // Ranked horizontal bars, one or two series per row. Names sit left of the bars, or on their own
  // line above them when they are long (opts.above) or the chart is narrow.
  function barsH(fig, rows, opts) {
    const series = opts.series, W = widthOf(fig, 280, opts.max || 720);
    const above = opts.above || ((opts.left || 170) > 120 && W < 520);
    const bh = 11, gap = 2, block = series.length * bh + (series.length - 1) * gap;
    const rowH = above ? block + 30 : Math.max(24, block + 16);
    const m = { l: above ? 1 : (opts.left || 170), r: 60, t: 4, b: 6 };
    const H = m.t + rows.length * rowH + m.b;
    const x = d3.scaleLinear().domain([0, d3.max(rows, (r) => d3.max(series, (s) => s.value(r))) || 1]).range([m.l, W - m.r]);
    const svg = svgIn(fig, W, H);
    if (!above) svg.append("line").attr("x1", m.l).attr("x2", m.l).attr("y1", m.t).attr("y2", H - m.b).attr("stroke", css("--axis"));
    rows.forEach((r, i) => {
      const y0 = m.t + i * rowH, g = svg.append("g");
      const top = above ? y0 + 20 : y0 + (rowH - block) / 2;
      g.append("text").attr("class", "name").attr("x", above ? 0 : m.l - 10).attr("y", above ? y0 + 12 : y0 + rowH / 2)
        .attr("dy", above ? 0 : "0.32em").attr("text-anchor", above ? "start" : "end").text(fitted(opts.name(r), above ? W - 4 : m.l - 14));
      series.forEach((s, k) => {
        const v = s.value(r), yb = top + k * (bh + gap);
        const w = Math.max(0, x(v) - m.l), rad = Math.min(3, w / 2);
        const color = typeof s.color === "function" ? s.color(r) : s.color;
        g.append("path").attr("fill", color)
          .attr("d", `M${m.l},${yb}h${w - rad}q${rad},0 ${rad},${rad}v${bh - 2 * rad}q0,${rad} ${-rad},${rad}h${-(w - rad)}Z`);
        g.append("text").attr("class", "value").attr("x", x(v) + 6).attr("y", yb + bh / 2).attr("dy", "0.32em")
          .text(opts.format ? opts.format(v) : num(v));
      });
      g.append("rect").attr("x", 0).attr("y", y0).attr("width", W).attr("height", rowH).attr("fill", "transparent")
        .on("pointermove", (evt) => tip.show(evt, el("div", {}, el("b", {}, opts.name(r))),
          series.map((s) => tipRow(typeof s.color === "function" ? s.color(r) : s.color, s.label,
                                   opts.format ? opts.format(s.value(r)) : num(s.value(r)), "")),
          opts.extra ? opts.extra(r) : null))
        .on("pointerleave", () => tip.hide());
    });
  }

  function labPairs(d) {
    const fig = $("lab-pairs"), labs = d.labs, idx = new Map(labs.map((l, i) => [l.submitter_id, i]));
    const room = widthOf(fig, 560, 860), gutter = room < 760 ? 210 : 320;
    const cell = Math.max(26, Math.min(40, Math.floor((room - gutter - 10) / labs.length)));
    const W = gutter + labs.length * cell + 10, H = 26 + labs.length * cell + 6;
    const share = (p) => (p.shared ? p.opposite / p.shared : 0);
    const pairs = d.pairs.filter((p) => p.shared >= 50);
    const max = d3.max(pairs, share) || 0.01;
    const ramp = d3.scaleLinear().domain([0, max]).range(["#eceef2", css("--ink")]).interpolate(d3.interpolateRgb);
    const svg = svgIn(fig, W, H + 22);
    labs.forEach((l, i) => {
      svg.append("text").attr("class", "name").attr("x", gutter - 30).attr("y", 26 + i * cell + cell / 2).attr("dy", "0.32em")
        .attr("text-anchor", "end").text(fitted(l.submitter, gutter - 36)).append("title").text(l.submitter);
      svg.append("text").attr("x", gutter - 10).attr("y", 26 + i * cell + cell / 2).attr("dy", "0.32em")
        .attr("text-anchor", "end").text(i + 1);
      svg.append("text").attr("x", gutter + i * cell + cell / 2).attr("y", 14).attr("text-anchor", "middle").text(i + 1);
    });
    pairs.forEach((p) => {
      const a = idx.get(p.lab_a), b = idx.get(p.lab_b);
      [[a, b], [b, a]].forEach(([r, c]) => {
        const s = share(p), g = svg.append("g").attr("transform", `translate(${gutter + c * cell},${26 + r * cell})`);
        g.append("rect").attr("x", 1).attr("y", 1).attr("width", cell - 2).attr("height", cell - 2).attr("rx", 2).attr("fill", ramp(s));
        g.append("text").attr("x", cell / 2).attr("y", cell / 2).attr("dy", "0.32em").attr("text-anchor", "middle")
          .attr("style", `fill:${s > max * 0.5 ? "#fff" : css("--ink")};font-size:${cell < 34 ? 11 : 12}px`).text(d3.format(".1f")(s * 100));
        g.append("rect").attr("width", cell).attr("height", cell).attr("fill", "transparent")
          .on("pointermove", (evt) => tip.show(evt,
            el("div", {}, el("b", {}, pct1(s)), " on opposite sides"),
            el("div", { class: "t" }, labs[r].submitter), el("div", { class: "t" }, labs[c].submitter),
            el("div", { class: "t" }, `${num(p.opposite)} of ${num(p.shared)} variants both reported`)))
          .on("pointerleave", () => tip.hide());
      });
    });
    svg.append("text").attr("x", gutter).attr("y", H + 14)
      .text("Numbers are percent. Pairs with fewer than 50 shared variants are left blank.");
    numbers(fig, [
      { head: "Lab", cell: (p) => labs[idx.get(p.lab_a)].submitter },
      { head: "Other lab", cell: (p) => labs[idx.get(p.lab_b)].submitter },
      { head: "Variants both reported", num: true, cell: (p) => num(p.shared) },
      { head: "On opposite sides", num: true, cell: (p) => num(p.opposite) },
      { head: "Share", num: true, cell: (p) => pct1(share(p)) }],
      pairs.slice().sort((a, b) => share(b) - share(a)));
  }

  function disagreement(d) {
    const n = d.now;
    $("disagree-say").textContent =
      `In the newest copy, ${num(n.with_two_or_more_labs)} variants are reported by two or more labs. For ` +
      `${num(n.both_sides)} of them, at least one lab says disease-causing or likely so while another says ` +
      `uncertain or harmless; for ${num(n.path_vs_benign)}, one lab says disease-causing and another says harmless.`;
    chart(() => lineChart($("disagree-time"), d.over_time, [
      { key: "both_sides", label: "a lab on each side of the line", color: css("--ink") },
      { key: "path_vs_benign", label: "disease-causing against harmless", color: css("--quiet") }]));
    chart(() => barsH($("disagree-genes"), d.genes.slice(0, 14), {
      left: 64, name: (g) => g.gene,
      series: [{ label: "variants with a lab on each side", value: (g) => g.both_sides, color: css("--ink") }],
      extra: (g) => el("div", { class: "t" }, `${num(g.variants)} variants of this gene in ClinVar`) }));
    numbers($("disagree-genes"), [
      { head: "Gene", cell: (g) => g.gene },
      { head: "A lab on each side", num: true, cell: (g) => num(g.both_sides) },
      { head: "Disease-causing against harmless", num: true, cell: (g) => num(g.path_vs_benign) },
      { head: "Variants of the gene", num: true, cell: (g) => num(g.variants) }], d.genes);
    chart(() => labPairs(d));
  }

  // ---- why labs change a label -----------------------------------------------------------
  let REASON_NAMES = {};
  function evidence(ev) {
    REASON_NAMES = ev.reasons || {};
    const fig = $("evidence-reasons"), say = $("evidence-say");
    if (!ev.tagged) {
      say.textContent = "No lab note has been read yet. Run jobs/11_evidence_tag.py to fill this section.";
      fig.hidden = true;
      return;
    }
    const agree = ev.agreement
      ? ` On ${ev.agreement.n} changes labelled by hand, the model picked the same reason for ${pct0(ev.agreement.accuracy)} (kappa ${ev.agreement.kappa.toFixed(2)}).`
      : " Its answers have not been checked against labels made by hand yet, so read the bars as a first look.";
    say.textContent =
      `When a lab moves a variant across the line, it often writes a note. An open language model (${ev.model}), ` +
      `running on this laptop's GPU, read the note before and after each move and named the main kind of evidence from a fixed list. ` +
      `${num(ev.tagged)} of ${num(ev.candidates)} moves with a note have been read (${ev.first_month} to ${ev.last_month}).` + agree;
    const toward = ev.by_direction["toward disease-causing"] || {}, away = ev.by_direction["away from disease-causing"] || {};
    const rows = Object.keys(REASON_NAMES).map((k) => ({ key: k, name: REASON_NAMES[k], toward: toward[k] || 0, away: away[k] || 0 }))
      .sort((a, b) => (b.toward + b.away) - (a.toward + a.away));
    chart(() => barsH(fig, rows, { max: 760, left: 216, name: (r) => r.name, series: [
      { label: "moves to the disease-causing side", value: (r) => r.toward, color: css("--toward") },
      { label: "moves away from it", value: (r) => r.away, color: css("--away") }] }));
    legend(fig.querySelector(".legend"), [
      { color: css("--toward"), label: "moves to the disease-causing side" },
      { color: css("--away"), label: "moves away from it" }]);
    numbers(fig, [{ head: "Reason", cell: (r) => r.name },
      { head: "To the disease-causing side", num: true, cell: (r) => num(r.toward) },
      { head: "Away from it", num: true, cell: (r) => num(r.away) }], rows);

    const sel = $("evidence-filter");
    sel.replaceChildren(el("option", { value: "" }, "every reason"),
      ...rows.filter((r) => r.key !== "not_stated").map((r) => el("option", { value: r.key }, r.name.toLowerCase())));
    const draw = () => table($("evidence-examples"), [
      { head: "Variant", cls: "v", cell: variantCell },
      { head: "Lab", cell: (e) => e.submitter },
      { head: "Copy", cell: (e) => e.month },
      { head: "Lab's label before", cell: (e) => e.prev_classification },
      { head: "Lab's label after", cell: (e) => e.classification },
      { head: "Reason (model)", cell: (e) => REASON_NAMES[e.reason] },
      { head: "Words from the lab's note", cell: (e) => (e.quote ? `“${e.quote}”` : "") }],
      (ev.examples || []).filter((e) => !sel.value || e.reason === sel.value).slice(0, 120),
      { page: 8, pick: (e) => openVariant(e.variation_id) });
    sel.addEventListener("change", draw);
    draw();
  }

  // ---- model ----------------------------------------------------------------------------
  // A boosted-tree model in XGBoost is the average of several fits; say how far one fit alone moves.
  function spread(m) {
    const one = (m.single_fits_test || []).map((s) => s.hits_top_10000);
    if (one.length < 2) return "";
    return ` Each XGBoost model is the average of ${one.length} fits that differ only in the random seed; ` +
      `one fit of the full model alone finds ${d3.min(one)} to ${d3.max(one)} of the crossings in its top 10,000.`;
  }

  function model(rep) {
    const say = $("model-say");
    if (!rep.models) { say.textContent = "The model has not been trained yet."; return; }
    const order = ["logistic_risk_factors", "xgb_variant_table", "mllib_gbt_all", "xgb_all"].filter((k) => rep.models[k]);
    const full = rep.models.xgb_all.test;
    const chance = full.base_rate * 10000;
    say.textContent =
      `The models learned from the copies of ${rep.split.train[0]} to ${rep.split.validation[0]} and were tested on the ` +
      `${rep.split.test[0]} copy, whose 12 months of outcomes no model saw: ${num(full.n)} variants on a side, of which ` +
      `${num(full.positives)} (${d3.format(".2%")(full.base_rate)}) crossed. Choosing 10,000 at random would find about ${Math.round(chance)}. ` +
      `AUROC is the chance that a variant that crossed gets a higher score than one that did not (0.5 = guessing).` +
      spread(rep.models.xgb_all);
    const rows = order.map((k) => ({ key: k, ...rep.models[k] }));
    chart(() => barsH($("model-hits"), rows, { above: true, name: (r) => r.name + (r.engine.startsWith("Spark") ? " (Spark)" : ""),
      series: [{ label: "crossed within 12 months", value: (r) => r.test.hits_top_10000,
                 color: (r) => (r.key === "xgb_all" ? css("--ink") : css("--quiet")) }] }));
    table($("model-table"), [
      { head: "Model", cls: "wide", cell: (r) => r.name },
      { head: "Engine", cell: (r) => r.engine },
      { head: "Features", num: true, cell: (r) => r.features },
      { head: "AUROC", num: true, cell: (r) => r.test.auroc.toFixed(3) },
      { head: "Average precision", num: true, cell: (r) => r.test.average_precision.toFixed(3) },
      { head: "Hits in top 100", num: true, cell: (r) => num(r.test.hits_top_100) },
      { head: "Hits in top 1,000", num: true, cell: (r) => num(r.test.hits_top_1000) },
      { head: "Hits in top 10,000", num: true, cell: (r) => num(r.test.hits_top_10000) },
      { head: "Hits in top 100,000", num: true, cell: (r) => (r.test.hits_top_100000 == null ? "" : `${num(r.test.hits_top_100000)} (${pct0(r.test.hits_top_100000 / r.test.positives)} of all)`) },
      { head: "Training rows", num: true, cell: (r) => num(r.train_rows) },
      { head: "Training time", num: true, cell: (r) => `${r.fit_seconds} s` }], rows);
    const imp = rep.feature_importance.slice(0, 12);
    const isLab = (f) => f.group === "lab submissions";
    chart(() => barsH($("model-importance"), imp, { above: true, name: (f) => f.plain, format: pct1,
      series: [{ label: "share of gain", value: (f) => f.share_of_gain, color: (f) => (isLab(f) ? css("--ink") : css("--quiet")) }] }));
    legend($("model-importance").querySelector(".legend"), [
      { color: css("--ink"), label: `from each lab's own submissions, new in this project (${pct0(rep.gain_share_lab_submissions)} of the gain)` },
      { color: css("--quiet"), label: "from ClinVar's combined label and its history" }]);
    numbers($("model-importance"), [{ head: "Feature", cell: (f) => f.plain }, { head: "Group", cell: (f) => f.group },
      { head: "Share of gain", num: true, cell: (f) => pct1(f.share_of_gain) }], rep.feature_importance);
  }

  // ---- pipeline ---------------------------------------------------------------------------
  const STEP_NAMES = { check_ncbi: "Ask NCBI for a new copy", download: "Download the file", parse: "Parse the XML",
    history: "Add the copy to the history", events: "Find what changed", features: "Build the features",
    score: "Score every variant", evidence_candidates: "Find lab moves with a note",
    evidence_tag: "Read the new notes", serving: "Rebuild the look-up tables", export: "Write the dashboard files",
    report: "Report" };
  let RUNS = [];

  function runSteps() {
    const run = RUNS.find((r) => r.release && (r.steps || []).length) || RUNS.find((r) => (r.steps || []).length > 2);
    const fig = $("run-steps");
    fig.hidden = !run;
    if (!run) return;
    $("run-steps-title").textContent = run.release
      ? `Steps of the run that loaded the ${run.release.split(" ")[0]} copy (${run.minutes} minutes in all)`
      : `Steps of the run started ${run.start}`;
    const steps = run.steps, W = widthOf(fig, 480, 860), rowH = 24, m = { l: W < 620 ? 176 : 216, r: 70, t: 22, b: 6 };
    const H = m.t + steps.length * rowH + m.b;
    const x = d3.scaleLinear().domain([0, d3.max(steps, (s) => s.start_min + s.minutes) || 1]).nice().range([m.l, W - m.r]);
    const svg = svgIn(fig, W, H).attr("aria-label", "Steps of one run of the schedule, by minute");
    svg.append("g").attr("class", "grid").selectAll("line").data(x.ticks(6)).join("line")
      .attr("x1", x).attr("x2", x).attr("y1", m.t - 4).attr("y2", H - m.b);
    svg.append("g").selectAll("text").data(x.ticks(6)).join("text").attr("x", x).attr("y", 10)
      .attr("text-anchor", "middle").text((t) => `${t} min`);
    steps.forEach((s, i) => {
      const cy = m.t + i * rowH + rowH / 2, w = Math.max(2, x(s.start_min + s.minutes) - x(s.start_min));
      svg.append("text").attr("class", "name").attr("x", m.l - 10).attr("y", cy).attr("dy", "0.32em")
        .attr("text-anchor", "end").text(STEP_NAMES[s.step] || s.step);
      svg.append("rect").attr("x", x(s.start_min)).attr("y", cy - 5.5).attr("width", w).attr("height", 11).attr("rx", Math.min(3, w / 2))
        .attr("fill", s.state === "failed" ? css("--toward") : s.state === "running" ? css("--quiet") : css("--ink"));
      svg.append("text").attr("class", "value").attr("x", x(s.start_min) + w + 6).attr("y", cy).attr("dy", "0.32em")
        .text(s.minutes >= 1 ? `${s.minutes.toFixed(1)} min` : `${Math.round(s.minutes * 60)} s`);
    });
    numbers(fig, [{ head: "Step", cell: (s) => STEP_NAMES[s.step] || s.step },
      { head: "Started at minute", num: true, cell: (s) => s.start_min.toFixed(1) },
      { head: "Minutes", num: true, cell: (s) => s.minutes.toFixed(1) }, { head: "Result", cell: (s) => s.state }], steps);
  }

  function pipeline(p, releases, rep, ev) {
    const pr = p.parse, c = p.checks || {};
    $("pipeline-say").textContent =
      `Everything on this page comes from ${num(pr.files)} release files (${pr.compressed_gb} GB compressed XML), ` +
      `processed on one 18-core laptop with Spark in local mode. Page data written ${p.generated}.`;
    const steps = [
      ["Parse", `One Spark task per release file streams the XML and writes Parquet: ${num(pr.submission_rows)} ` +
        `lab-submission rows and ${num(pr.variant_rows)} variant records, in ${pr.core_hours} core-hours.`],
      ["Compare", `Spark SQL window functions line up every variant and every submission with the copy before: ` +
        `${num(d3.sum(releases, (r) => r.submissions_new))} new submissions, ` +
        `${num(d3.sum(releases, (r) => r.submissions_changed))} label changes by labs, ` +
        `${num(d3.sum(releases, (r) => r.submissions_removed))} withdrawals.`],
      ["Predict", rep.models ? `Gradient-boosted trees (${rep.models.xgb_all.fits_averaged ? `the average of ${rep.models.xgb_all.fits_averaged} fits, ` : ""}` +
        `${rep.final_model.trees} trees, ${rep.models.xgb_all.features} features) ` +
        `score every variant on a side; trained on ${num(rep.final_model.train_rows)} rows.` : "Not trained yet."],
      ["Read the notes", ev.tagged ? `${ev.model} named the evidence behind ${num(ev.tagged)} lab moves.` : "Not run yet."],
      ["Serve", "Histories are compressed into runs and sorted by variant, so any variant is looked up in milliseconds."],
      ["Repeat", "An Airflow schedule asks NCBI every morning for a new copy and reruns the steps for it."]];
    $("pipeline-steps").replaceChildren(...steps.map(([b, t]) => el("li", {}, el("b", {}, b), el("span", {}, t))));
    const rows = [];
    const same = (a, b) => el("span", { class: a === b ? "ok" : "no" }, a === b ? "same" : "differs");
    if (c.A_monthly_counts) {
      const a = c.A_monthly_counts, b = c.B_history_rows, e = c.C_label_changes, d = c.D_headline, paper = c.paper;
      rows.push(["Monthly copies with the same number of variants", num(a.months_compared), num(a.months_equal), same(a.months_compared, a.months_equal)]);
      rows.push(["Rows of the study's history table (variant by month) with an identical label", num(b.rows_compared), num(b.same_label), same(b.rows_compared, b.same_label)]);
      rows.push(["Label changes in the study's list", num(e.events_in_paper), num(e.identical), same(e.events_in_paper, e.identical)]);
      if (c.releases_in_paper_span >= 149) {
        rows.push(["Variants ever seen", num(paper.total_variants), num(d.total_variants), same(paper.total_variants, d.total_variants)]);
        rows.push(["Variants whose label ever changed", num(paper.variants_with_changes), num(d.variants_with_changes), same(paper.variants_with_changes, d.variants_with_changes)]);
        rows.push(["Label changes", num(paper.label_changes), num(d.label_changes), same(paper.label_changes, d.label_changes)]);
        rows.push(["Variants with a care-changing change", num(paper.care_changing_variants), num(d.care_changing_variants), same(paper.care_changing_variants, d.care_changing_variants)]);
      }
    }
    table($("checks"), [{ head: "Check", cell: (r) => r[0] }, { head: "Published study", num: true, cell: (r) => r[1] },
      { head: "This pipeline", num: true, cell: (r) => r[2] }, { head: "", cell: (r) => r[3] }], rows,
      { empty: "The checks have not been run yet." });
    const drawRuns = () => table($("runs"), [{ head: "Started", cell: (r) => r.start },
      { head: "How", cell: (r) => r.kind }, { head: "Result", cell: (r) => r.state },
      { head: "Copy loaded", cell: (r) => r.release }, { head: "Minutes", num: true, cell: (r) => r.minutes },
      { head: "Longest steps", cell: (r) => r.longest }], RUNS,
      { page: 8, empty: "No run of the schedule yet." });
    RUNS = p.airflow_runs || [];
    drawRuns();
    chart(runSteps);
    fetchJson("api/runs").then((res) => { RUNS = res.runs; drawRuns(); runSteps(); }).catch(() => {});
  }

  // ---- the bar at the top: mark the section in view -----------------------------------------
  function followScroll() {
    const links = new Map([...document.querySelectorAll(".mast nav a")].map((a) => [a.getAttribute("href").slice(1), a]));
    const seen = new IntersectionObserver((entries) => {
      entries.forEach((e) => {
        if (!e.isIntersecting) return;
        links.forEach((a, id) => { if (id === e.target.id) a.setAttribute("aria-current", "true"); else a.removeAttribute("aria-current"); });
      });
    }, { rootMargin: "-30% 0px -65% 0px" });
    links.forEach((a, id) => { if ($(id)) seen.observe($(id)); });
  }

  // ---- start --------------------------------------------------------------------------------
  const files = ["releases", "latest", "watchlist", "disagreement", "evidence", "model", "pipeline"];
  Promise.all(files.map((f) => fetchJson(`data/${f}.json`))).then(([releases, latest, watch, dis, ev, rep, pipe]) => {
    RELEASES = releases;
    REASON_NAMES = ev.reasons || {};
    chart(() => careLine(releases));
    newest(latest);
    watchlist(watch);
    disagreement(dis);
    evidence(ev);
    model(rep);
    pipeline(pipe, releases, rep, ev);
    followScroll();
    const query = new URLSearchParams(location.search);
    const want = query.get("v");
    // ?only=<section> shows one section alone, for a screenshot or a link: top, newest, watch,
    // variant (with ?v=<id>), disagree, evidence, model, pipeline. ?gene=<symbol> fills the watch list's gene box.
    const only = query.get("only");
    if (only) {
      document.body.classList.add("only");
      document.querySelectorAll("main > section").forEach((sec) => {
        const name = sec.id || "top";
        if (name !== (only === "1" ? "variant" : only)) sec.classList.add("off");
      });
    }
    if (query.get("gene")) {
      $("watch-gene").value = query.get("gene");
      $("watch-gene").dispatchEvent(new Event("input"));
    }
    if (want) { history.scrollRestoration = "manual"; openVariant(want, true); }

    let width = innerWidth, timer;
    addEventListener("resize", () => {
      if (innerWidth === width) return;
      width = innerWidth;
      clearTimeout(timer);
      timer = setTimeout(() => { CHARTS.forEach((draw) => draw()); if (SHOWN) tracks(SHOWN); }, 160);
    });
  }).catch((err) => {
    document.querySelector("main").prepend(el("p", { class: "say" },
      `The page data could not be read (${err.message}). Run jobs/15_export.py, then open this page through dashboard/serve.py.`));
  });
  // A copy on a static host says what it holds.
  server.then((up) => (up ? null : fetchJson("data/manifest.json"))).then((m) => {
    if (!m || !m.saved) return;
    $("saved").textContent = `This is a saved copy of the page, without the project's server: the gene box answers ` +
      `for the ${num(m.saved.genes)} genes named here, and ${num(m.saved.variants)} variants can be opened. ` +
      `The server looks up any variant in ClinVar.`;
    $("saved").hidden = false;
  }).catch(() => {});

  $("find").addEventListener("submit", (e) => {
    e.preventDefault();
    const q = $("find-q").value.trim();
    if (!q) return;
    const id = /^(?:VCV0*)?(\d+)(?:\.\d+)?$/i.exec(q);     // a Variation ID or a VCV accession
    if (id) return openVariant(id[1]);
    $("watch-gene").value = q;
    $("watch-gene").dispatchEvent(new Event("input"));
    $("watch").scrollIntoView({ block: "start" });
  });
})();
