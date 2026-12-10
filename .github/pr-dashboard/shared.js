// Shared by every page of the dashboard site (main, reviewers, authors), so the pages cannot drift.
// Each page defines DATA (its data, filled in by generate.py) and ROOT (the relative path from the page to the
// site root, "./" or "../") in a script before this file, and its own code after it.
const $ = id => document.getElementById(id);
const esc = s => String(s ?? "").replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
// Every duration on the page is the exact time from an event to the page's generation time (generatedAtIso,
// not the browser clock), cut down to whole hours under a day, then whole days; "<1h" under an hour or when
// the event is later than the generation time. since(): exact seconds from an ISO timestamp, null when missing.
const GEN = Date.parse(DATA.generatedAtIso);
const since = ts => { const t = ts ? Date.parse(ts) : NaN; return Number.isNaN(t) ? null : (GEN - t) / 1000; };
const dur = s => { if (s == null || Number.isNaN(s)) return "-"; const h = s / 3600; return h < 1 ? "<1h" : h < 24 ? `${Math.floor(h)}h` : `${Math.floor(h / 24)}d`; };
const STAGE_ORDER = ["draft", "review", "changes", "maintainer", "approved"];
const STAGE_CLASS = {draft: "mute", review: "info", changes: "bad", maintainer: "warn", approved: "ok"};
const STATUS = {"Approved": ["ok", "approved"], "Changes requested": ["bad", "changes requested"], "Commented": ["info", "commented"], "Pending": ["mute", "not reviewed"]};
const L = DATA.stageLabels;
const prByNum = Object.fromEntries((DATA.prs || []).map(p => [p.number, p]));
// A person's login: a link to their GitHub profile for a user, plain text for a bot or a deleted account.
const person = (l, kind) => kind === "user" ? `<a href="https://github.com/${encodeURIComponent(l)}">${esc(l)}</a>` : esc(l);
// "1 PR" / "N PRs".
const nPRs = n => `${n} ${n === 1 ? "PR" : "PRs"}`;
const prLink = p => `<a href="${esc(p.url)}">#${p.number}</a>`;

const CHECKS = {
  pass: ["ok", "CI passing", "GitHub reports the head commit's check rollup as successful"],
  fail: ["bad", "CI failing", "GitHub reports the head commit's check rollup as failing"],
  pending: ["warn", "CI running", "GitHub reports the head commit's check rollup as pending"],
  none: ["mute", "no CI", "GitHub reports no check rollup for the head commit"],
};
function checksCell(p) {
  const [cls, label, tip] = CHECKS[p.checks];
  const n = p.checks === "fail" && p.failedChecks ? p.failedChecks : 0;
  let h;
  if (n && p.checksNeedAction)
    h = `<span class="pill warn" title="${n} check${n > 1 ? "s are" : " is"} waiting for someone to act (for example DCO or a workflow approval). The PR is still counted under failing CI in the cards and filters.">CI needs action (${n})</span>`;
  else
    h = `<span class="pill ${cls}" title="${n ? `${n} check${n > 1 ? "s" : ""} failed, timed out, ${n > 1 ? "were" : "was"} cancelled or need${n > 1 ? "" : "s"} action` : tip}">${label}${n ? ` (${n})` : ""}</span>`;
  if (p.conflict) h += `<span class="pill bad" title="GitHub reports a merge conflict with the base branch">merge conflict</span>`;
  else if (p.mergeable === "UNKNOWN") h += `<span class="pill mute" title="GitHub has not finished checking whether this PR merges cleanly">merge check pending</span>`;
  return h;
}
const stageCell = p => `<span class="pill ${STAGE_CLASS[p.stage]}">${esc(L[p.stage])}</span>`;
// Another reviewer's status, short; "re-requested" when GitHub asked them again after their latest review.
const revLabel = r => (r.dismissed ? "dismissed" : STATUS[r.status][1]) + (r.reRequested ? ", re-requested" : "");
function reviewerCell(p, skip) {
  const rs = p.reviewers.filter(r => r.login !== skip);
  if (!rs.length) return `<span class="mute">none</span>`;
  return rs.map(r => `<span class="pill ${STATUS[r.status][0]}" title="${esc(r.pool)} pool, ${r.via}">${esc(r.login)}${r.via === "auto" ? " (auto)" : ""}: ${revLabel(r)}</span>`).join("");
}
// Cells shared by the All open PRs table, every per-reviewer table and every per-author table, so they cannot drift.
const prCells = p => ({
  pr: `<td class="num">${prLink(p)}</td>`, title: `<td class="pr-title">${esc(p.title)}${truncCell(p)}</td>`,
  author: `<td>${person(p.author, p.authorKind)}</td>`, age: `<td class="num">${dur(since(p.createdAt))}</td>`,
  idle: `<td class="num">${dur(since(p.lastHumanActivityAt))}</td>`, checks: `<td>${checksCell(p)}</td>`, stage: `<td>${stageCell(p)}</td>`,
});
const truncCell = p => p.truncated.length ? ` <span class="pill warn" title="Only part of this PR's ${esc(p.truncated.join(", "))} was read">partial data</span>` : "";

// Site navigation, the same on every page; current: the label of this page. A folder link opened from a local
// folder (file://) shows a directory listing, so there the links name index.html.
const PAGES = [["", "Home"], ["reviewers/", "Reviewers"], ["authors/", "Authors"], ["backports/", "Backports"]];
const href = path => ROOT + path + (globalThis.location?.protocol === "file:" ? "index.html" : "");
function siteNav(current) {
  $("nav").innerHTML = PAGES.map(([path, label]) =>
    `<a href="${href(path)}"${label === current ? ' aria-current="page"' : ""}>${label}</a>`).join("");
}

// Freshness line: intro (HTML), then when the data was generated and how long ago; a warning when over an hour.
function freshLine(intro) {
  $("sub").innerHTML = `${intro}
  Generated ${esc(DATA.generatedAt)} (<span id="ago"></span>) from GitHub's pull request data.`;
  freshness();
  setInterval(freshness, 60000);
}
function freshness() {
  const mins = Math.max(0, Math.round((Date.now() - Date.parse(DATA.generatedAtIso)) / 60000));
  $("ago").textContent = mins < 60 ? `${mins} min ago` : `${Math.floor(mins / 60)} h ${mins % 60} min ago`;
  const st = $("stale");
  st.hidden = mins <= 60;
  st.textContent = `This page is ${$("ago").textContent.replace(" ago", "")} old. It normally refreshes every 20 minutes, so the update job may be failing.`;
}

// Headline cards: the same row on the main page and the reviewers page.
const S = DATA.summary;
const cards = [
  [S.open, "open PRs"],
  [dur(S.medianAgeSeconds), "median age"],
  [S.oldest ? `<a href="${esc(S.oldest.url)}">${dur(S.oldest.ageSeconds)}</a>` : "-", S.oldest ? `oldest (#${S.oldest.number})` : "oldest"],
  [S.noHumanReview, "no human review (non-draft)"],
  [S.failing, `failing CI (${S.failingAndConflict} also conflicted)`],
  [S.conflicts, "merge conflicts" + (S.mergePending ? ` (+${S.mergePending} pending)` : "") + ` (${S.failingAndConflict} also failing CI)`],
  [S.drafts, "drafts"],
  [S.stages.maintainer, "ready for maintainer"],
  [S.stages.approved, "approved by maintainer"],
  [dur(S.medianIdleHumanSeconds), "median idle (human)"],
];
// pick: the indexes of the cards to show (default all).
function drawCards(pick = cards.map((_, i) => i)) {
  $("cards").innerHTML = pick.map(i => cards[i]).map(([v, k]) => `<div class="card" role="group" aria-label="${esc(k)}"><div class="v">${v}</div><div class="k">${esc(k)}</div></div>`).join("");
}

// Sortable lists. heads: header cells with data-k (the row field to sort on), class "num" for numbers, and a
// button; st: {key, dir}. The first click on a column sorts numbers largest first and text A to Z; the next
// click on it flips the order. Ties keep the order tie() gives.
const byKey = (st, tie) => (a, b) => {
  const x = a[st.key], y = b[st.key];
  return (typeof x === "string" ? x.localeCompare(y, undefined, {sensitivity: "base"}) : x - y) * st.dir || tie(a, b);
};
function sortable(heads, st, draw) {
  for (const th of heads) {
    th.querySelector("button").addEventListener("click", () => {
      if (st.key === th.dataset.k) st.dir = -st.dir;
      else { st.key = th.dataset.k; st.dir = th.classList.contains("num") ? -1 : 1; }
      draw();
    });
  }
}
function markSort(heads, st) {
  for (const th of heads) {
    if (th.dataset.k === st.key) th.setAttribute("aria-sort", st.dir > 0 ? "ascending" : "descending");
    else th.removeAttribute("aria-sort");
  }
}
