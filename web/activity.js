/* Existing page supplies api(), esc(), and API-key storage. No third-party chart dependency. */
const Activity = (() => {
  const el = id => document.getElementById(id);
  let ticket = 0, opened = false, selected = null, timer = null;
  const money = v => Number(v || 0).toLocaleString(undefined, {style:"currency",currency:"USD",maximumFractionDigits:0});
  const date = v => v ? new Date(v * 1000).toLocaleString() : "—";
  // Keep the source's fractional seconds; Date.toLocaleString would discard them.
  const exactTime = v => v ? v.replace("T"," ").replace(/Z$/, " UTC") : "Unavailable";
  const venueName = v => v === "polymarket" ? "Polymarket" : "Kalshi";
  const contractButton = r => `<button data-ac-contract="${esc(r.market_id)}" data-ac-contract-venue="${esc(r.venue)}">View on ${venueName(r.venue)} ↗</button>`;
  const num = v => v == null ? "—" : Number(v).toLocaleString();
  const pct = v => v == null ? "—" : (v * 100).toFixed(1) + "%";
  const score = v => v == null ? "unscored" : Number(v).toFixed(1);
  const td = v => `<td>${esc(v == null ? "—" : String(v))}</td>`;
  const metricReason = status => ({pending:"Awaiting calculation",available:"Available",missing_window_prices:"Missing fresh five-minute endpoint prices",insufficient_history:"Fewer than 100 prior windows or 3 UTC dates",no_preceding_book:"No book captured before this episode",stale_book:"Preceding book is more than 60 seconds old",incomplete_execution_data:"Episode fills are incomplete",invalid_execution_data:"Invalid execution quantity",invalid_book:"Invalid order-book levels",empty_book_side:"Missing displayed bid or ask depth",crossed_book:"Crossed order book"}[status] || status || "Awaiting calculation");
  const points = v => v == null ? "—" : `${v>=0?"+":""}${(v*100).toFixed(2)} pp`;
  const shockCell = m => `<td title="${esc(metricReason(m?.shock_status))}">${m?.shock_percentile==null?(m?.shock_status==="pending"?"Pending":"Unavailable"):`<b>${score(m.shock_percentile)} / 100</b>`}<div class="meta">5m: ${points(m?.shock_change)}</div></td>`;
  const liquidityCell = m => `<td title="${esc(metricReason(m?.liquidity_status))}">${m?.liquidity_ratio==null?(m?.liquidity_status==="pending"?"Pending":"Unavailable"):`<b>${pct(m.liquidity_ratio)}</b><div class="meta">trade size / depth</div>`}</td>`;
  function metricDetail(m={}) {
    const a=m.shock_details||{},b=m.liquidity_details||{};
    return `<section id="ac-risk-metrics"><h3>Probability-shock percentile</h3>
      <p><b>${m.shock_percentile==null?esc(metricReason(m.shock_status)):score(m.shock_percentile)+" / 100"}</b> · five-minute change ${points(m.shock_change)}</p>
      <p class="note">Ranks the absolute five-minute move against earlier non-overlapping five-minute windows in this same venue, contract and outcome token. Ties receive half weight. This is a historical rank, not a forecast probability.</p>
      <dl><dt>Earlier comparison windows</dt><dd>${num(a.sample_count)} across ${num(a.sample_utc_days)} UTC dates</dd><dt>Minimum history</dt><dd>100 windows across 3 UTC dates</dd><dt>Lookback</dt><dd>Up to 30 days before the episode</dd><dt>First / last baseline endpoint</dt><dd>${esc(exactTime(a.baseline_first_end==null?null:new Date(a.baseline_first_end*1000).toISOString()))}<br>${esc(exactTime(a.baseline_last_end==null?null:new Date(a.baseline_last_end*1000).toISOString()))}</dd><dt>Starting / ending token price</dt><dd>${pct(a.start_price)} / ${pct(a.end_price)}</dd><dt>Observed endpoint times (UTC)</dt><dd>${esc(exactTime(a.start_observed_ts==null?null:new Date(a.start_observed_ts*1000).toISOString()))}<br>${esc(exactTime(a.end_observed_ts==null?null:new Date(a.end_observed_ts*1000).toISOString()))}</dd></dl>
      <p class="note">Execution-price proxy: median price at the latest observed timestamp, within 60 seconds of each endpoint. Missing windows are excluded. Bid/ask bounce can affect the result; probability level and time to expiry are not matched in this version.</p>
      <h3>Liquidity consumption</h3><p><b>${m.liquidity_ratio==null?esc(metricReason(m.liquidity_status)):pct(m.liquidity_ratio)+" of displayed depth"}</b></p>
      <p class="note">BUY quantity is compared with ask quantity within five probability points of the best ask; SELL quantity with bid quantity within five points of the best bid. Mixed episodes show both sides; the headline is the larger ratio.</p>
      ${Object.entries(b.sides||{}).map(([side,v])=>`<div class="ac-card"><b>${esc(side)}: ${pct(v.ratio)}</b><p>${num(v.executed_quantity)} executed contracts / ${num(v.depth_quantity)} displayed ${esc(v.book_side)} contracts · best price ${pct(v.best_price)}</p></div>`).join("")}
      <dl><dt>Preceding book captured (UTC)</dt><dd>${esc(exactTime(b.book_ts==null?null:new Date(b.book_ts*1000).toISOString()))}</dd><dt>Book age at first execution</dt><dd>${b.book_age_seconds==null?"—":Number(b.book_age_seconds).toFixed(3)+" seconds"}</dd><dt>Book source</dt><dd class="ac-break">${esc(b.book_source||"Unavailable")}</dd></dl>
      <p class="note">Uses one captured book strictly before the episode, at most 60 seconds old. Measures trade size relative to visible depth, not proven book depletion. Replenishment and hidden orders are not measured. Values can exceed 100%.</p>
      <p class="meta">Calculated ${date(m.updated_at)} · ${esc(m.metric_version||"Awaiting calculation")}</p></section>`;
  }
  function shell() {
    el("activity").innerHTML = `<div id="ac-main"><header><h2>Unusual activity</h2><p>Trading episodes, historical evidence and model results</p><button id="ac-refresh">Refresh</button></header>
      <p id="ac-status" role="status">Loading activity data…</p><div id="ac-counts" class="rs-tiles"></div>
      <div class="ac-controls"><input id="ac-search" placeholder="Search markets, e.g. Jensen" aria-label="Search activity markets"><select id="ac-venue" aria-label="Venue"><option value="all">Both venues</option><option>polymarket</option><option>kalshi</option></select>
      <select id="ac-sort" aria-label="Order"><option value="anomaly">Most unusual</option><option value="recent">Most recent</option><option value="shock">Highest shock percentile</option><option value="liquidity">Highest liquidity consumption</option></select>
      <label>Min anomaly percentile <input id="ac-min" type="number" value="0" min="0" max="100" style="width:65px"></label><label>Min executed $ <input id="ac-notional" type="number" value="1000" min="0" style="width:90px"></label><label>Min shock percentile <input id="ac-shock" type="number" value="0" min="0" max="100" style="width:65px"></label><label>Min liquidity % <input id="ac-liquidity" type="number" value="0" min="0" style="width:65px"></label></div>
      <div class="tabs" id="ac-tabs"><button data-ac-tab="episodes" aria-selected="true">Episodes</button><button data-ac-tab="models">Model results</button><button data-ac-tab="coverage">Data coverage</button><button data-ac-tab="dataset">Training data</button><button data-ac-tab="metrics">Risk metrics</button></div><div id="ac-content"></div>
      <p class="note">Anomaly scores are percentiles within the captured training population. Repricing forecasts are experimental, uncalibrated estimates. Review labels are recorded separately. Historical depth and public-news coverage are shown when available.</p></div>
      <aside id="ac-detail"><p class="note">Select an episode to inspect its evidence.</p></aside>`;
    el("ac-refresh").onclick = refresh;
    for (const id of ["ac-search","ac-venue","ac-sort","ac-min","ac-notional","ac-shock","ac-liquidity"]) el(id).onchange = () => loadTab("episodes");
    el("ac-tabs").onclick = e => { const b=e.target.closest("[data-ac-tab]"); if(b) loadTab(b.dataset.acTab); };
    el("ac-content").onclick = e => {
      const b=e.target.closest("[data-ac-contract]");
      if(b){openContract(b);return;}
      const r=e.target.closest("[data-ac-episode]");if(r) detail(r.dataset.acEpisode);
    };
  }
  async function openContract(button) {
    const w=window.open("about:blank","_blank");if(w)w.opener=null;
    button.disabled=true;
    try {
      const d=await api(`/activity/contracts/${encodeURIComponent(button.dataset.acContractVenue)}/${encodeURIComponent(button.dataset.acContract)}`);
      if(w)w.location.replace(d.url);else el("ac-status").innerHTML=`Popup blocked. <a href="${esc(d.url)}" target="_blank" rel="noopener noreferrer">View contract ↗</a>`;
    } catch(e){if(w)w.close();el("ac-status").textContent=e.message;}
    finally{button.disabled=false;}
  }
  async function refresh() {
    const t=++ticket;
    try {
      const d=await api("/activity/status"); if(t!==ticket)return;
      el("ac-status").textContent = d.initialized ? `Worker: ${d.status.replaceAll("_"," ")} · Last published ${date(d.heartbeat?.updated_at)} · News timeline: ${d.news_coverage}` : "Activity worker is initializing. Historical data will appear as collection progresses.";
      el("ac-counts").innerHTML = [["Markets",d.counts.markets],["Executions",d.counts.trades],["Episodes",d.counts.episodes],["Outcome labels",d.counts.labelled],["Recorded books",d.counts.books]].map(([k,v])=>`<div><span>${esc(k)}</span><b>${num(v||0)}</b></div>`).join("");
      await loadTab(document.querySelector("#ac-tabs [aria-selected=true]")?.dataset.acTab || "episodes");
    } catch(e) {el("ac-status").textContent=e.message;}
  }
  async function loadTab(tab) {
    const t=++ticket;
    for(const b of el("ac-tabs").querySelectorAll("button"))b.setAttribute("aria-selected",String(b.dataset.acTab===tab));
    el("ac-content").innerHTML='<p class="note">Loading…</p>';
    try {
      if(tab==="episodes") {
        const d=await api("/activity/episodes",{q:el("ac-search").value,venue:el("ac-venue").value,sort:el("ac-sort").value,minimum:el("ac-min").value,min_notional:el("ac-notional").value,min_shock:el("ac-shock").value,min_liquidity:Number(el("ac-liquidity").value)/100,limit:100});if(t!==ticket)return;
        el("ac-content").innerHTML = d.items.length ? `<div style="overflow-x:auto"><table class="rs-table"><thead><tr><th>Market / episode</th><th>Trade / outcome</th><th>Executed</th><th>Anomaly percentile</th><th>Shock percentile (5m)</th><th>Liquidity consumption</th><th>Price</th><th>Evidence</th><th>First execution (UTC)</th></tr></thead><tbody>${d.items.map(r=>`<tr tabindex="0" data-ac-episode="${esc(r.episode_id)}"><td><b>${esc(r.title)}</b><div class="meta">${esc(r.venue)} · ${r.n_fills} fills</div></td>${td(r.trade_description)}${td(money(r.notional))}${td(score(r.anomaly))}${shockCell(r.risk_metrics)}${liquidityCell(r.risk_metrics)}${td(pct(r.price))}${td(r.quality.book_available?"Trades + book":"Trades only")}${td(exactTime(r.execution_at))}</tr>`).join("")}</tbody></table></div>` : '<p class="note">No matching episodes yet. Inspect Data coverage for collection progress or broaden the filters.</p>';
      } else if(tab==="models") {
        const d=await api("/activity/models");if(t!==ticket)return;
        el("ac-content").innerHTML=d.items.length?d.items.map(r=>{const m=r.metrics;return `<article class="ac-card"><h3>${esc(r.model_type)}</h3><p>Model ${esc(r.model_id)} · ${esc(r.status)} · trained ${date(r.updated_at)}</p><dl><dt>Training episodes</dt><dd>${num(m.training_rows)}</dd><dt>Event families</dt><dd>${num(m.family_count)}</dd><dt>Historical book examples in training</dt><dd>${num(m.book_training_rows)}</dd><dt>Forecast status</dt><dd>${esc(m.supervised_status)}</dd><dt>Forecast training / positive episodes</dt><dd>${num(m.supervised_training_rows)} / ${num(m.supervised_training_positives)}</dd><dt>Forecast validation gate</dt><dd>${esc(m.forecast_gate||"insufficient training labels")} · shadow only</dd><dt>Outcome target</dt><dd>${esc(m.label_definition)}</dd></dl><p class="note">${esc(m.label_source)}. ${esc((m.limitations||[]).join(". "))}</p><h4>Untouched chronological test</h4><pre>${esc(JSON.stringify(m.test||{status:"insufficient labelled test data"},null,2))}</pre><h4>Unseen event-family test</h4><pre>${esc(JSON.stringify(m.unseen_family_test||{status:"not available"},null,2))}</pre><details><summary>Feature list and dataset fingerprint</summary><p>${esc(m.feature_names.join(", "))}</p><code>${esc(r.dataset_hash)}</code></details></article>`;}).join(""):'<p class="note">Training waits for enough independent historical episodes and time coverage. No synthetic training rows are inserted.</p>';
      } else if(tab==="coverage") {
        const d=await api("/activity/coverage",{q:el("ac-search").value,limit:200});if(t!==ticket)return;
        el("ac-content").innerHTML=`<p class="note">Complete means the endpoint pagination was exhausted for that partition, not that all historical order books exist. Missing and capped imports remain explicit.</p><table class="rs-table"><tr><th>Market</th><th>Source</th><th>State</th><th>Rows observed</th><th>Earliest execution (UTC)</th><th>Issue</th></tr>${d.items.map(r=>`<tr><td>${esc(r.title)}<div>${contractButton(r)}</div></td>${td(`${r.venue} / ${r.mode||"queued"}`)}${td(r.state||"queued")}${td(num(r.rows_seen))}${td(exactTime(r.first_execution_at))}${td(r.error)}</tr>`).join("")}</table><h3>Raw and historical archives</h3>${d.archives.length?`<table class="rs-table"><tr><th>Source</th><th>State</th><th>Bytes</th><th>Recorded</th></tr>${d.archives.map(r=>`<tr>${td(r.source)}${td(r.state)}${td(num(r.size_bytes))}${td(date(r.updated_at))}</tr>`).join("")}</table>`:'<p class="note">Archive manifests will appear after capture or import.</p>'}`;
      } else if(tab==="metrics") {
        const d=await api("/activity/metrics");if(t!==ticket)return;
        const shock=d.coverage.filter(r=>r.shock_status==="available").reduce((n,r)=>n+r.episodes,0),liquid=d.coverage.filter(r=>r.liquidity_status==="available").reduce((n,r)=>n+r.episodes,0);
        el("ac-content").innerHTML=`<h3>Derived risk metrics</h3><p>${num(shock)} episodes with shock percentiles · ${num(liquid)} with valid preceding depth · ${num(d.pending)} awaiting calculation.</p><p class="note">Computed continuously from published execution and book history. Historical backfill resumes automatically. Sorting and filters cover all computed episodes, not just the visible page.</p>
          <article class="ac-card"><h3>Probability-shock percentile</h3><p>Absolute five-minute odds movement ranked against earlier non-overlapping five-minute windows for the same venue, contract and outcome token. Percentile = 100 × (smaller moves + half of equal moves) / comparison count.</p><p>Requires at least 100 comparison windows across 3 UTC dates, drawn from the preceding 30 days. Each endpoint needs an observed execution price no more than 60 seconds old. Baseline windows end at or before the current window starts.</p><p class="note">Uses execution prices, not quoted probabilities. Missing windows stay missing. A high percentile describes rarity in captured history; it does not predict the next move.</p></article>
          <article class="ac-card"><h3>Liquidity consumption</h3><p>Executed contract quantity divided by displayed quantity on the relevant book side within five probability points of the best price. BUY uses asks; SELL uses bids. Mixed episodes show separate ratios and rank by the larger one.</p><p>Requires a valid book captured strictly before the first fill and at most 60 seconds old. Ratios above 100% are allowed because orders can replenish.</p><p class="note">This measures trade size relative to displayed depth. It does not establish that the trade removed liquidity or caused the price move. Historical books cannot be reconstructed from executions alone.</p></article>
          <h3>Calculation coverage</h3><table class="rs-table"><tr><th>Shock status</th><th>Liquidity status</th><th>Episodes</th><th>Last calculated</th></tr>${d.coverage.map(r=>`<tr>${td(metricReason(r.shock_status))}${td(metricReason(r.liquidity_status))}${td(num(r.episodes))}${td(date(r.computed_at))}</tr>`).join("")}</table><p class="meta">${esc(d.definitions.version)}</p>`;
      } else {
        const d=await api("/activity/dataset",{limit:1000});if(t!==ticket)return;
        el("ac-content").innerHTML=`<p>${esc(d.target||"")}. Showing ${d.items.length} rows.</p><button id="ac-export">Download these training rows</button><table class="rs-table"><tr><th>Market</th><th>Trade / outcome</th><th>First execution (UTC)</th><th>Scoring cutoff (UTC)</th><th>Shock percentile (5m)</th><th>Liquidity consumption</th><th>Label</th><th>Reason</th><th>Feature version</th></tr>${d.items.slice(0,100).map(r=>`<tr data-ac-episode="${esc(r.episode_id)}"><td>${esc(r.venue+":"+r.market_id)}<div>${contractButton(r)}</div></td>${td(r.trade_description)}${td(exactTime(r.execution_at))}${td(exactTime(r.feature_cutoff_at))}${shockCell(r.risk_metrics)}${liquidityCell(r.risk_metrics)}${td(r.label==null?"unlabelled":r.label)}${td(r.label_details.reason)}${td(r.feature_version)}</tr>`).join("")}</table>`;
        el("ac-export").onclick=()=>{const a=document.createElement("a");a.href=URL.createObjectURL(new Blob([d.items.map(x=>JSON.stringify(x)).join("\n")],{type:"application/x-ndjson"}));a.download="activity-training.jsonl";a.click();setTimeout(()=>URL.revokeObjectURL(a.href),1000);};
      }
    } catch(e){if(t===ticket)el("ac-content").textContent=e.message;}
  }
  function chart(trades,cutoff) {
    if(trades.length<2)return '<p class="note">Insufficient executions for a price chart.</p>';
    const start=trades[0].ts,end=trades[trades.length-1].ts,lo=Math.min(...trades.map(x=>x.price)),hi=Math.max(...trades.map(x=>x.price));
    const x=t=>10+(t-start)/Math.max(1,end-start)*360,y=p=>95-(p-lo)/Math.max(.01,hi-lo)*80;
    return `<svg viewBox="0 0 380 115" role="img" aria-label="Observed execution prices around the episode"><polyline points="${trades.map(t=>`${x(t.ts)},${y(t.price)}`).join(" ")}" fill="none" stroke="var(--question)" stroke-width="2"/><line x1="${x(cutoff)}" x2="${x(cutoff)}" y1="5" y2="100" stroke="var(--issuer)" stroke-dasharray="4"/><text x="10" y="112" fill="var(--muted)" font-size="10">${esc(pct(lo))}–${esc(pct(hi))} · dashed line: feature cutoff · executions, not quotes</text></svg>`;
  }
  async function detail(id) {
    selected=id;el("ac-detail").textContent="Loading evidence…";
    try {
      const d=await api(`/activity/episodes/${encodeURIComponent(id)}`);if(selected!==id)return;
      const e=d.episode,s=d.scores[0],f=e.features;
      el("ac-detail").innerHTML=`<div class="kind">${esc(e.venue)} · ${esc(e.market_id)}</div><h2>${esc(e.title)}</h2>
       <p><strong>${esc(e.trade_description)}</strong> · ${esc(e.exposure)} exposure</p><p>${money(e.notional)} across ${e.n_fills} fills · ${esc(e.outcome)} price ${pct(e.price)}</p>
       <dl><dt>First execution (UTC)</dt><dd>${esc(exactTime(e.first_execution_at))}</dd><dt>Last retained execution (UTC)</dt><dd>${esc(exactTime(e.last_execution_at))}</dd><dt>Scoring cutoff (UTC)</dt><dd>${esc(exactTime(e.feature_cutoff_at))}</dd></dl>
       <p>${e.contract_url?`<a id="ac-venue-link" href="${esc(e.contract_url)}" target="_blank" rel="noopener noreferrer">View on ${venueName(e.venue)} ↗</a>`:'Venue link temporarily unavailable'} · <button id="ac-explore">Explore in app</button></p>
       ${e.venue==="kalshi"?'<p class="note">Kalshi executions are expressed on the YES book. SELL YES corresponds to NO exposure.</p>':""}
       ${metricDetail(e.risk_metrics)}
       <h3>Episode executions</h3><p class="note">Exact venue execution timestamps in UTC, at the precision supplied by the source. ${d.execution_count===e.n_fills?`${num(d.execution_count)} fills.`:`${num(d.execution_count)} of ${num(e.n_fills)} episode fills remain in the active data; older fills may be archived.`}${d.executions_truncated?` Showing the first ${num(d.executions.length)} retained fills.`:""}</p>
       ${d.executions.length?`<div style="overflow-x:auto" tabindex="0" role="region" aria-label="Episode execution details"><table class="rs-table" id="ac-executions" style="white-space:nowrap"><thead><tr><th>Executed at (UTC)</th><th>Trade / outcome</th><th>Exposure</th><th>Quantity</th><th>Price</th><th>Executed $</th></tr></thead><tbody>${d.executions.map(t=>`<tr>${td(exactTime(t.execution_at))}${td(t.trade_description)}${td(t.exposure)}${td(num(t.size))}${td(pct(t.price))}${td(Number(t.notional).toLocaleString(undefined,{style:"currency",currency:"USD",minimumFractionDigits:2,maximumFractionDigits:2}))}</tr>`).join("")}</tbody></table></div>`:'<p class="note">Individual fills are no longer in the active data. The stored first execution time is shown above.</p>'}
       <h3>Market execution context</h3>${chart(d.trades,e.cutoff_ts)}
       <h3>Observed characteristics</h3>${(s?.reasons||["Waiting for a trained model"]).map(r=>`<p>${esc(r)}</p>`).join("")}
       <dl><dt>Anomaly percentile</dt><dd>${score(s?.anomaly)}</dd><dt>Repricing score</dt><dd>${s?.repricing_score==null?"Not available":pct(s.repricing_score)+" · experimental, uncalibrated"}</dd><dt>Wallet evidence</dt><dd>${esc(e.quality.wallet_scope)}</dd><dt>Book evidence</dt><dd>${e.quality.book_available?"Observed preceding book":"Unavailable"}</dd><dt>News context</dt><dd>${esc(e.quality.news_context)}</dd><dt>Observed outcome label</dt><dd>${e.label==null?esc(e.label_details.reason):e.label+" · "+esc(e.label_details.target)}</dd></dl>
       <p class="note">Forecast evidence: ${esc(s?.forecast_status||"waiting for model")}. Review-ranking score: ${s?.review_score==null?"waiting for sufficient review labels":pct(s.review_score)+" · experimental"}.</p>
       <details><summary>Features available at cutoff</summary><pre>${esc(JSON.stringify(f,null,2))}</pre></details><details><summary>Wallet address</summary><p class="ac-break">${esc(e.wallet||"Not exposed by venue")}</p></details>
       <h3>Label this episode</h3><form id="ac-review"><select name="label" aria-label="Review label"><option value="worth_reviewing">Worth investigating</option><option value="public_information">Explained by public information</option><option value="inconclusive">Inconclusive</option><option value="external_finding">Documented external finding</option></select><textarea name="note" maxlength="4000" rows="3" placeholder="Evidence and reasoning" aria-label="Review note"></textarea><input name="evidence_url" type="url" placeholder="Source URL (required for external finding)" aria-label="Evidence URL"><button>Save review label</button><p id="ac-review-status" role="status"></p></form>
       <h3>Recorded reviews (${d.reviews.length})</h3>${d.reviews.map(r=>`<div class="ac-card"><b>${esc(r.label)}</b><p>${esc(r.note)}</p><span class="meta">${date(r.updated_at)}</span></div>`).join("")}`;
      el("ac-explore").onclick=()=>{document.querySelector('nav button[data-view="explore"]').click();select(d.market_node);};
      el("ac-review").onsubmit=async ev=>{ev.preventDefault();const body=Object.fromEntries(new FormData(ev.target));const p=el("ac-review-status");try{const key=localStorage.getItem("apiKey");const r=await fetch(`/activity/episodes/${encodeURIComponent(id)}/reviews`,{method:"POST",headers:{"Content-Type":"application/json",...(key?{"X-API-Key":key}:{})},body:JSON.stringify(body)});if(!r.ok)throw Error((await r.text()).slice(0,250));await detail(id);}catch(err){p.textContent=err.message;}};
    } catch(e){el("ac-detail").textContent=e.message;}
  }
  return {open(){if(!opened){shell();opened=true;}refresh();if(!timer)timer=setInterval(()=>{if(document.body.classList.contains("activity"))refresh();},60000);}};
})();
