// Post / update a concise "CI timing" comment on the PR of a finished Dev or
// Cloud workflow run. One comment per workflow, keyed by TITLE, so each push
// updates in place.
//
// Dev   : 2-line parallel path summary (test_unit vs build -> tests), single
//         compact table comparing `this PR` against `main`, hiding < 1 min
//         jitter, linking the slowest job in each group, and folding fast
//         unchanged (< 5 min) groups into one summary line.
// Cloud : release builds per arch with inline breakdown, docker, benchmark.

const BASELINE_RUNS = 10;
const FLAG_MIN = 1.0; // |delta| < FLAG_MIN is hidden as jitter; >= FLAG_MIN is bold
const WARN_MIN = 3.0; // delta >= WARN_MIN adds a warning sign
const FAST_GROUP_MIN = 5.0; // green groups below this with |delta| < FLAG_MIN fold together

const WORKFLOWS = {
    Dev: { title: '## ⏱ CI timing · Dev', baseline: 'main.yml', ciBuildBaseline: 'dev.yml' },
    Cloud: { title: '## ⏱ CI timing · Cloud (PR image)', baseline: 'cloud.yml' },
};

// Downstream Dev test groups, matched against job names from reuse.linux.yml.
const DEV_GROUPS = [
    ['sqllogic standalone', /^linux \/ sqllogic \/ standalone \(/],
    ['sqllogic cluster', /^linux \/ sqllogic \/ cluster \(/],
    ['sqllogic stage', /^linux \/ sqllogic \/ stage \(/],
    ['sqllogic other', /^linux \/ sqllogic \/ (standalone_|cluster_with|ee|management_mode)/],
    ['stateless', /^linux \/ test_stateless_/],
    ['stateful', /^linux \/ test_stateful_/],
    ['compat', /^linux \/ test_compat_/],
    ['meta / logs / lineage / udf', /^linux \/ test_(meta|metactl|logs|lineage|sandbox_udf)/],
    ['ee', /^linux \/ test_ee_/],
    ['private_tasks', /^linux \/ test_private_tasks/],
    ['fuzz', /^linux \/ test_fuzz_/],
];

const min = (a, b) => (new Date(b) - new Date(a)) / 60000;
const round1 = (x) => (Number.isFinite(x) ? Math.round(x * 10) / 10 : NaN);
const median = (xs) => {
    const v = xs.filter((x) => Number.isFinite(x)).sort((a, b) => a - b);
    if (!v.length) return NaN;
    const m = Math.floor(v.length / 2);
    return v.length % 2 ? v[m] : (v[m - 1] + v[m]) / 2;
};
const fmt = (x, unit = 'min') => (Number.isFinite(x) ? `${round1(x).toFixed(1)} ${unit}` : '—');
const fmtShort = (x) => (Number.isFinite(x) ? `${round1(x).toFixed(1)}m` : '—');

// Compare 1-decimal displayed values so `this PR` - `main` always matches the
// printed columns, and hide sub-1-minute runner jitter as `—`.
function delta1(a, b) {
    return Number.isFinite(a) && Number.isFinite(b) ? round1(round1(a) - round1(b)) : NaN;
}

function fmtDelta(a, b, unit = 'min') {
    const d = delta1(a, b);
    if (!Number.isFinite(d) || Math.abs(d) < FLAG_MIN) return '—';
    const s = `${d >= 0 ? '+' : '−'}${Math.abs(d).toFixed(1)} ${unit}`;
    if (d >= WARN_MIN) return `**${s}** ⚠️`;
    return `**${s}**`;
}

const isFailedJob = (j) =>
    Boolean(j && j.conclusion && !['success', 'skipped', 'neutral'].includes(j.conclusion));

async function listJobs(github, context, runId) {
    return github.paginate(github.rest.actions.listJobsForWorkflowRun, {
        owner: context.repo.owner,
        repo: context.repo.repo,
        run_id: runId,
        per_page: 100,
    });
}

// Parse a build job log into phases using cargo's timestamped "Compiling" lines.
//   crates : first Compiling -> last Compiling before enterprise-query/binaries
//            (parallel phase; databend-query starts inside it)
//   query  : from there -> Compiling databend-enterprise-query (or binaries);
//            only databend-query codegen is running by then
//   link   : Compiling databend-binaries -> Finished
async function buildBreakdown(github, context, core, jobId) {
    let log;
    try {
        const res = await github.rest.actions.downloadJobLogsForWorkflowRun({
            owner: context.repo.owner,
            repo: context.repo.repo,
            job_id: jobId,
        });
        log = typeof res.data === 'string' ? res.data : Buffer.from(res.data).toString('utf8');
    } catch (e) {
        core.warning(`log for job ${jobId}: ${e.message}`);
        return null;
    }
    const ts = (line) => (line.match(/^(\S+)/) || [])[1];
    const lines = log.split('\n');
    let first = null, lastOther = null, ee = null, bins = null, finished = null;
    let hits = null, requests = null;
    const strip = (s) => s.replace(/\x1b\[[0-9;]*m/g, '');
    for (const raw of lines) {
        const line = strip(raw);
        const m = line.match(/^(\S+) +Compiling (\S+) /);
        if (m) {
            const t = m[1], crate = m[2];
            if (!first) first = t;
            if (crate === 'databend-enterprise-query') ee = ee || t;
            else if (crate === 'databend-binaries') bins = bins || t;
            else if (!ee && !bins) lastOther = t;
            continue;
        }
        // build_linux may invoke cargo several times (one per --bin); take the
        // last Finished and sum sccache stats across invocations.
        if (/ Finished `?\w+`? profile/.test(line)) finished = ts(line);
        let s;
        if ((s = line.match(/Compile requests executed\s+(\d+)/))) requests = (requests || 0) + +s[1];
        else if ((s = line.match(/Cache hits\s+(\d+)\s*$/))) hits = (hits || 0) + +s[1];
    }
    if (!first || !finished) return null;
    const queryEnd = ee || bins || finished;
    return {
        crates: lastOther ? min(first, lastOther) : NaN,
        query: lastOther && queryEnd ? min(lastOther, queryEnd) : NaN,
        link: bins ? min(bins, finished) : NaN,
        hit: requests ? (100 * hits) / requests : NaN,
    };
}

function fmtBreakdownInline(bd) {
    if (!bd) return '';
    const parts = [];
    if (Number.isFinite(bd.crates)) parts.push(`crates ${fmtShort(bd.crates)}`);
    if (Number.isFinite(bd.query)) parts.push(`query ${fmtShort(bd.query)}`);
    if (Number.isFinite(bd.link) && round1(bd.link) >= 0.2) parts.push(`link ${fmtShort(bd.link)}`);
    if (Number.isFinite(bd.hit)) parts.push(`sccache ${bd.hit.toFixed(1)}%`);
    return parts.length ? ` *(${parts.join(' · ')})*` : '';
}

function runStartMs(jobs) {
    const starts = jobs
        .filter((j) => j.started_at && j.conclusion !== 'skipped')
        .map((j) => +new Date(j.started_at))
        .filter(Number.isFinite);
    return starts.length ? Math.min(...starts) : NaN;
}

function runWall(jobs) {
    const js = jobs.filter((j) => j.started_at && j.completed_at && j.conclusion !== 'skipped');
    if (!js.length) return NaN;
    const a = Math.min(...js.map((j) => +new Date(j.started_at)));
    const b = Math.max(...js.map((j) => +new Date(j.completed_at)));
    return (b - a) / 60000;
}

function jobDur(j) {
    return j && j.started_at && j.completed_at && j.conclusion !== 'skipped' ? min(j.started_at, j.completed_at) : NaN;
}

function shortJobLabel(groupName, jobName) {
    if (/^sqllogic (standalone|cluster|stage)$/.test(groupName)) {
        const m = jobName.match(/\((.+)\)$/);
        if (m) return m[1];
    }
    if (groupName === 'sqllogic other') {
        return jobName.replace(/^linux \/ sqllogic \/ /, '');
    }
    return jobName.replace(/^linux \/ test_/, '').replace(/^linux \/ /, '');
}

function linkJob(label, url) {
    const code = `\`${label}\``;
    return url ? `[${code}](${url})` : code;
}

// ---------------------------------------------------------------- Dev

async function devMetrics(github, context, core, run, jobs, withBreakdown) {
    const by = (name) => jobs.find((j) => j.name === name);
    const build = by('linux / build');
    const check = by('linux / check');
    const mac = by('mac_check');
    const isTestUnit = (name) => name === 'linux / test_unit' || name.startsWith('linux / test_unit (');
    const unitJobs = jobs
        .filter((j) => isTestUnit(j.name) && j.conclusion !== 'skipped')
        .sort((a, b) => a.name.localeCompare(b.name, undefined, { numeric: true }));
    const unitDurs = unitJobs.map(jobDur).filter(Number.isFinite);
    const unitEnds = unitJobs.filter((j) => j.completed_at).map((j) => +new Date(j.completed_at));
    const startMs = runStartMs(jobs);
    const failedJobs = jobs.filter((j) => j.conclusion !== 'skipped' && j.name !== 'ready' && isFailedJob(j));

    const m = {
        total: runWall(jobs),
        gate: build && build.started_at && Number.isFinite(startMs) ? (+new Date(build.started_at) - startMs) / 60000 : NaN,
        build: jobDur(build),
        build_failed: isFailedJob(build),
        build_end_ms: build && build.completed_at ? +new Date(build.completed_at) : NaN,
        check: jobDur(check),
        check_failed: isFailedJob(check),
        check_end_ms: check && check.completed_at ? +new Date(check.completed_at) : NaN,
        test_unit: unitDurs.length ? Math.max(...unitDurs) : NaN,
        test_unit_shards: unitDurs,
        test_unit_failed: unitJobs.some(isFailedJob),
        test_unit_end_ms: unitEnds.length ? Math.max(...unitEnds) : NaN,
        mac_check: jobDur(mac),
        mac_check_failed: isFailedJob(mac),
        mac_check_end_ms: mac && mac.completed_at ? +new Date(mac.completed_at) : NaN,
        failed_count: failedJobs.length,
        breakdown: null,
        groups: {},
        downstream: NaN,
        downstream_end_ms: NaN,
        queue_p50: NaN,
        queue_max: NaN,
        jobs: 0,
    };

    if (build && build.completed_at) {
        const ds = jobs.filter(
            (j) =>
                j.name.startsWith('linux / ') &&
                !['linux / build', 'linux / check', 'linux / info'].includes(j.name) &&
                !isTestUnit(j.name) &&
                j.conclusion !== 'skipped' &&
                j.started_at &&
                j.completed_at
        );
        m.jobs = ds.length;
        if (ds.length) {
            const endMs = Math.max(...ds.map((j) => +new Date(j.completed_at)));
            m.downstream_end_ms = endMs;
            m.downstream = (endMs - +new Date(build.completed_at)) / 60000;
            const q = ds.map((j) => min(build.completed_at, j.started_at)).filter((x) => x >= 0);
            m.queue_p50 = median(q);
            m.queue_max = q.length ? Math.max(...q) : NaN;
        }
        for (const [name, re] of DEV_GROUPS) {
            const matching = ds
                .filter((j) => re.test(j.name))
                .map((j) => ({ job: j, dur: jobDur(j), failed: isFailedJob(j) }))
                .filter((x) => Number.isFinite(x.dur))
                .sort((a, b) => b.dur - a.dur);
            if (!matching.length) continue;
            const slowest = matching[0];
            const firstFailed = matching.find((x) => x.failed);
            m.groups[name] = {
                max: slowest.dur,
                n: matching.length,
                failed: Boolean(firstFailed),
                slowest_label: shortJobLabel(name, slowest.job.name),
                slowest_url: slowest.job.html_url || '',
                slowest_failed: slowest.failed,
                failed_label: firstFailed ? shortJobLabel(name, firstFailed.job.name) : '',
                failed_url: firstFailed ? firstFailed.job.html_url || '' : '',
            };
        }
        if (withBreakdown) m.breakdown = await buildBreakdown(github, context, core, build.id);
    }
    return m;
}

function devParallelBlock(cur) {
    const paths = [];
    if (Number.isFinite(cur.test_unit)) {
        paths.push({
            key: 'test_unit',
            text: `test_unit ${fmtShort(cur.test_unit)}${cur.test_unit_failed ? ' [failed]' : ''}`,
            endMs: cur.test_unit_end_ms,
            dur: cur.test_unit,
        });
    }
    if (Number.isFinite(cur.build)) {
        const hasDs = Number.isFinite(cur.downstream) && cur.jobs > 0;
        const sum = hasDs ? round1(cur.build) + round1(cur.downstream) : cur.build;
        const text = hasDs
            ? `build ${fmtShort(cur.build)} ──► tests ${fmtShort(cur.downstream)}  (${fmtShort(sum)})`
            : `build ${fmtShort(cur.build)}${cur.build_failed ? ' [failed]' : ' (tests skipped)'}`;
        paths.push({
            key: 'build_tests',
            text,
            endMs: hasDs ? cur.downstream_end_ms : cur.build_end_ms,
            dur: sum,
        });
    }
    if (Number.isFinite(cur.mac_check)) {
        paths.push({
            key: 'mac_check',
            text: `mac_check ${fmtShort(cur.mac_check)}${cur.mac_check_failed ? ' [failed]' : ''}`,
            endMs: cur.mac_check_end_ms,
            dur: cur.mac_check,
        });
    }
    const maxOtherEnd = paths.length ? Math.max(...paths.map((p) => (Number.isFinite(p.endMs) ? p.endMs : -Infinity))) : -Infinity;
    if (Number.isFinite(cur.check) && (cur.check_failed || (Number.isFinite(cur.check_end_ms) && cur.check_end_ms > maxOtherEnd))) {
        paths.push({
            key: 'check',
            text: `check ${fmtShort(cur.check)}${cur.check_failed ? ' [failed]' : ''}`,
            endMs: cur.check_end_ms,
            dur: cur.check,
        });
    }
    if (paths.length < 2) return '';

    let winner = paths[0];
    for (const p of paths.slice(1)) {
        const pScore = Number.isFinite(p.endMs) ? p.endMs : p.dur;
        const wScore = Number.isFinite(winner.endMs) ? winner.endMs : winner.dur;
        if (pScore > wScore) winner = p;
    }
    const lines = paths.map((p, idx) => {
        const prefix = idx === 0 ? 'Parallel:  ' : '           ';
        const suffix = p === winner ? '  ◄── bottleneck' : '';
        return `${prefix}${p.text}${suffix}`;
    });
    return ['```text', ...lines, '```'].join('\n');
}

function formatGroupLabel(name, c) {
    if (c.n === 1 && c.slowest_label === name) {
        const linked = c.slowest_url ? `[${name}](${c.slowest_url})` : name;
        return c.failed ? `❌ ${linked}` : linked;
    }
    let detail;
    if (c.slowest_failed) {
        detail = `❌ ${linkJob(c.slowest_label, c.slowest_url)}`;
    } else if (c.failed && c.failed_label) {
        detail = `${linkJob(c.slowest_label, c.slowest_url)}, ❌ ${linkJob(c.failed_label, c.failed_url)}`;
    } else {
        detail = linkJob(c.slowest_label, c.slowest_url);
    }
    return `${name} *(${detail})*`;
}

function devTable(cur, base, run) {
    const row = (label, a, b, boldVals = false) => {
        const va = boldVals ? `**${fmt(a)}**` : fmt(a);
        const vb = boldVals && Number.isFinite(b) ? `**${fmt(b)}**` : fmt(b);
        return `| ${label} | ${va} | ${vb} | ${fmtDelta(a, b)} |`;
    };

    const hasFail = cur.failed_count > 0 || run.conclusion === 'failure';
    const statusIcon = hasFail ? '❌' : '✅';
    const totalDelta = fmtDelta(cur.total, base.total);
    const vsMain = Number.isFinite(base.total)
        ? ` vs main **${fmt(base.total)}**${totalDelta !== '—' ? ` (${totalDelta})` : ''}`
        : '';
    const failNote = cur.failed_count > 0 ? ` · *${cur.failed_count} failed*` : '';
    const attemptNote = run.run_attempt > 1 ? ` · attempt ${run.run_attempt}` : '';

    const lines = [
        `### ${statusIcon} [run ${run.id}](${run.html_url})${attemptNote} · **${fmt(cur.total)}**${vsMain}${failNote}`,
    ];

    const parallel = devParallelBlock(cur);
    if (parallel) lines.push('', parallel);

    lines.push(
        '',
        '| stage | this PR | main | Δ (≥1m) |',
        '|---|--:|--:|--:|',
        row('**total**', cur.total, base.total, true)
    );

    if (Number.isFinite(cur.test_unit) || Number.isFinite(base.test_unit)) {
        const shards = cur.test_unit_shards || [];
        const shardNote = shards.length > 1 ? ` *(${shards.length} shards: ${shards.map(fmtShort).join(', ')})*` : '';
        const failPrefix = cur.test_unit_failed ? '❌ ' : '';
        lines.push(row(`${failPrefix}**test_unit**${shardNote}`, cur.test_unit, base.test_unit));
    }

    const buildFail = cur.build_failed ? '❌ ' : '';
    lines.push(row(`${buildFail}**build**${fmtBreakdownInline(cur.breakdown)}`, cur.build, base.build));

    const checkDelta = delta1(cur.check, base.check);
    if (cur.check_failed || (Number.isFinite(checkDelta) && Math.abs(checkDelta) >= FLAG_MIN)) {
        lines.push(row(`${cur.check_failed ? '❌ ' : ''}**check**`, cur.check, base.check));
    }

    if (Number.isFinite(cur.mac_check)) {
        lines.push(row(`${cur.mac_check_failed ? '❌ ' : ''}**mac_check**`, cur.mac_check, base.mac_check));
    }

    if (cur.jobs > 0) {
        const qNote = Number.isFinite(cur.queue_p50) ? `, queue ${fmtShort(cur.queue_p50)}` : '';
        lines.push(row(`**tests after build** *(${cur.jobs} jobs${qNote})*`, cur.downstream, base.downstream));

        const entries = Object.entries(cur.groups).sort((a, b) => b[1].max - a[1].max);
        const shown = [];
        const fast = [];
        for (const [name, c] of entries) {
            const bMax = base.groups?.[name]?.max;
            const d = delta1(c.max, bMax);
            const significant = Number.isFinite(d) && Math.abs(d) >= FLAG_MIN;
            if (c.failed || round1(c.max) >= FAST_GROUP_MIN || significant) {
                shown.push([name, c, bMax]);
            } else {
                fast.push([name, c, bMax]);
            }
        }
        // Only fold when 2+ fast groups collapse together; 1 group takes the same 1 row unfolded.
        if (fast.length === 1) {
            shown.push(fast.pop());
        }

        const totalRows = shown.length + (fast.length > 0 ? 1 : 0);
        shown.forEach(([name, c, bMax], idx) => {
            const branch = idx === totalRows - 1 ? '└' : '├';
            lines.push(row(`${branch} ${formatGroupLabel(name, c)}`, c.max, bMax));
        });

        if (fast.length > 0) {
            const fastJobs = fast.reduce((acc, [, c]) => acc + c.n, 0);
            const fastMax = Math.max(...fast.map(([, c]) => c.max));
            const baseVals = fast.map(([, , bMax]) => bMax).filter(Number.isFinite);
            const fastBase = baseVals.length ? `≤ ${fmt(Math.max(...baseVals))}` : '—';
            lines.push(
                `| └ ${fast.length} fast groups *(${fastJobs} jobs, all < ${FAST_GROUP_MIN.toFixed(0)}m)* | ≤ ${fmt(fastMax)} | ${fastBase} | — |`
            );
        }
    }

    return lines.join('\n');
}

// ---------------------------------------------------------------- Cloud

async function cloudMetrics(github, context, core, run, jobs, withBreakdown) {
    const failedJobs = jobs.filter((j) => j.conclusion !== 'skipped' && isFailedJob(j));
    const m = {
        total: runWall(jobs),
        builds: {},
        docker: NaN,
        docker_failed: false,
        benchmark: NaN,
        benchmark_failed: false,
        toImage: NaN,
        failed_count: failedJobs.length,
    };
    const starts = jobs.filter((x) => x.started_at && x.conclusion !== 'skipped').map((x) => x.started_at).sort();
    for (const j of jobs) {
        const b = j.name.match(/^build \((x86_64|aarch64)/);
        if (b) {
            m.builds[b[1]] = {
                dur: jobDur(j),
                failed: isFailedJob(j),
                breakdown: withBreakdown ? await buildBreakdown(github, context, core, j.id) : null,
            };
        } else if (j.name === 'docker') {
            m.docker = jobDur(j);
            m.docker_failed = isFailedJob(j);
            if (j.completed_at && starts.length) m.toImage = min(starts[0], j.completed_at);
        } else if (j.name === 'benchmark' || j.name.startsWith('benchmark /')) {
            const d = jobDur(j);
            if (Number.isFinite(d)) m.benchmark = Number.isFinite(m.benchmark) ? Math.max(m.benchmark, d) : d;
            if (isFailedJob(j)) m.benchmark_failed = true;
        }
    }
    return m;
}

function cloudTable(cur, base, run) {
    const row = (label, a, b) => `| ${label} | ${fmt(a)} | ${fmt(b)} | ${fmtDelta(a, b)} |`;
    const hasFail = cur.failed_count > 0 || run.conclusion === 'failure';
    const statusIcon = hasFail ? '❌' : '✅';
    const imgDelta = fmtDelta(cur.toImage, base.toImage);
    const vsRecent = Number.isFinite(base.toImage)
        ? ` vs recent **${fmt(base.toImage)}**${imgDelta !== '—' ? ` (${imgDelta})` : ''}`
        : '';
    const failNote = cur.failed_count > 0 ? ` · *${cur.failed_count} failed*` : '';
    const lines = [
        `### ${statusIcon} [run ${run.id}](${run.html_url}) · **to image ${fmt(cur.toImage)}**${vsRecent}${failNote}`,
        '',
        '| stage | this PR | recent | Δ (≥1m) |',
        '|---|--:|--:|--:|',
    ];
    for (const arch of Object.keys(cur.builds).sort()) {
        const c = cur.builds[arch], b = base.builds?.[arch] || {};
        const failPrefix = c.failed ? '❌ ' : '';
        lines.push(row(`${failPrefix}**build ${arch}**${fmtBreakdownInline(c.breakdown)}`, c.dur, b.dur));
    }
    lines.push(row(`${cur.docker_failed ? '❌ ' : ''}docker (multi-arch)`, cur.docker, base.docker));
    if (Number.isFinite(cur.benchmark)) {
        lines.push(`| ${cur.benchmark_failed ? '❌ ' : ''}benchmark | ${fmt(cur.benchmark)} | — | only with \`ci-benchmark*\` |`);
    }
    return lines.join('\n');
}

// ---------------------------------------------------------------- baseline

function aggregateMetrics(objs) {
    const out = {};
    for (const k of new Set(objs.flatMap(Object.keys))) {
        const vals = objs.map((o) => o[k]).filter((v) => v !== undefined && v !== null);
        if (!vals.length) continue;
        if (typeof vals[0] === 'number') out[k] = median(vals);
        else if (typeof vals[0] === 'object' && !Array.isArray(vals[0])) out[k] = aggregateMetrics(vals);
    }
    return out;
}

async function baseline(github, context, core, workflowFile, metricsFn, excludeRunId, isValidRun) {
    let candidates = [];
    try {
        const params = {
            owner: context.repo.owner,
            repo: context.repo.repo,
            workflow_id: workflowFile,
            status: 'success',
            per_page: 30,
        };
        if (workflowFile === 'main.yml') params.branch = 'main';
        const { data } = await github.rest.actions.listWorkflowRuns(params);
        candidates = (data.workflow_runs || []).filter((r) => r.id !== excludeRunId);
    } catch (e) {
        core.warning(`baseline ${workflowFile}: ${e.message}`);
    }
    const all = [];
    for (const r of candidates) {
        if (all.length >= BASELINE_RUNS) break;
        try {
            const jobs = await listJobs(github, context, r.id);
            const m = await metricsFn(github, context, core, r, jobs, false);
            if (isValidRun && !isValidRun(m)) continue;
            all.push(m);
        } catch (e) {
            core.warning(`baseline ${workflowFile} run ${r.id}: ${e.message}`);
        }
    }
    return aggregateMetrics(all);
}

// `main.yml` builds `release` while `dev.yml` builds `ci`. Take test & downstream
// baselines from `main.yml` (skipping docs-only commits that did not build) and
// align `build` + equivalent `total` with recent successful `dev.yml` `ci` builds.
async function devBaseline(github, context, core, cfg, excludeRunId) {
    const hasBuild = (m) => Number.isFinite(m.build);
    const mainBase = await baseline(github, context, core, cfg.baseline, devMetrics, excludeRunId, hasBuild);
    if (!cfg.ciBuildBaseline) return mainBase;

    const ciBase = await baseline(github, context, core, cfg.ciBuildBaseline, devMetrics, excludeRunId, hasBuild);
    if (Number.isFinite(ciBase.build)) {
        mainBase.build = ciBase.build;
        const gate = Number.isFinite(ciBase.gate) ? ciBase.gate : 0.5;
        const buildPath = Number.isFinite(mainBase.downstream) ? ciBase.build + mainBase.downstream : ciBase.build;
        const paths = [buildPath, mainBase.test_unit].filter(Number.isFinite);
        if (paths.length) mainBase.total = gate + Math.max(...paths);
    }
    return mainBase;
}

// ---------------------------------------------------------------- comment

async function findPR(github, context, core, run) {
    if (run.pull_requests && run.pull_requests.length) return run.pull_requests[0].number;
    // For fork PRs, workflow_run.pull_requests is [] and commits/{sha}/pulls
    // does not index fork commits, so match open PRs by <head_owner>:<head_branch>.
    const headOwner = run.head_repository && run.head_repository.owner && run.head_repository.owner.login;
    if (headOwner && run.head_branch) {
        try {
            const { data } = await github.rest.pulls.list({
                owner: context.repo.owner,
                repo: context.repo.repo,
                state: 'open',
                head: `${headOwner}:${run.head_branch}`,
            });
            const matches = data.filter((p) => p.head && p.head.sha === run.head_sha);
            if (matches.length === 1) return matches[0].number;
            if (matches.length > 1) {
                core.warning(`PR lookup by head: ${matches.length} open PRs share ${headOwner}:${run.head_branch}@${run.head_sha}; skipping ambiguous match`);
                return null;
            }
        } catch (e) {
            core.warning(`PR lookup by head: ${e.message}`);
        }
    }
    try {
        const { data } = await github.rest.repos.listPullRequestsAssociatedWithCommit({
            owner: context.repo.owner,
            repo: context.repo.repo,
            commit_sha: run.head_sha,
        });
        const open = data.filter((p) => p.state === 'open');
        if (open.length === 1) return open[0].number;
        if (open.length > 1) {
            core.warning(`PR lookup: ${open.length} open PRs share commit ${run.head_sha}; skipping ambiguous match`);
            return null;
        }
    } catch (e) {
        core.warning(`PR lookup: ${e.message}`);
    }
    return null;
}

async function upsertComment(github, context, core, prNumber, title, body) {
    const comments = await github.paginate(github.rest.issues.listComments, {
        owner: context.repo.owner,
        repo: context.repo.repo,
        issue_number: prNumber,
        per_page: 100,
    });
    const existing = comments.find((c) => c.user.type === 'Bot' && c.body.startsWith(title));
    const full = `${title}\n\n${body}\n\n<sub>Durations exclude queue time unless noted; group rows show the slowest job. Δ hides &lt; ${FLAG_MIN.toFixed(0)} min jitter. Baseline = p50 of the last ${BASELINE_RUNS} successful runs (\`main\` for tests, recent \`Dev\` \`ci\` builds for build).</sub>`;
    if (existing) {
        await github.rest.issues.updateComment({ owner: context.repo.owner, repo: context.repo.repo, comment_id: existing.id, body: full });
        core.info(`updated comment ${existing.id}`);
    } else {
        await github.rest.issues.createComment({ owner: context.repo.owner, repo: context.repo.repo, issue_number: prNumber, body: full });
        core.info('created comment');
    }
}

async function runComment({ github, context, core }) {
    const run = context.payload.workflow_run;
    const cfg = WORKFLOWS[run.name];
    if (!cfg) {
        core.info(`workflow ${run.name} not tracked`);
        return;
    }
    if (run.event !== 'pull_request' && run.event !== 'pull_request_target') {
        core.info(`event ${run.event}, not a PR run`);
        return;
    }
    if (run.conclusion === 'cancelled') {
        core.info(`${run.name} run cancelled, leaving timing comment unchanged`);
        return;
    }
    const prNumber = await findPR(github, context, core, run);
    if (!prNumber) {
        core.info('no open PR for this run');
        return;
    }
    const jobs = await listJobs(github, context, run.id);

    let body;
    if (run.name === 'Dev') {
        const changes = jobs.find((j) => j.name === 'changes');
        const held = (changes?.steps || []).some((s) => s.name === 'Heavy CI Paused' && s.conclusion === 'success');
        if (held) {
            core.info('Dev run held by hold-ci, leaving timing comment unchanged');
            return;
        }
        const cur = await devMetrics(github, context, core, run, jobs, true);
        if (!Number.isFinite(cur.build)) {
            body = `### [run ${run.id}](${run.html_url}) · ${fmt(cur.total)}\n\nbuild skipped (no source changes).`;
        } else {
            const base = await devBaseline(github, context, core, cfg, run.id);
            body = devTable(cur, base, run);
        }
    } else {
        const cur = await cloudMetrics(github, context, core, run, jobs, true);
        if (!Object.keys(cur.builds).length) {
            core.info('no build jobs in Cloud run');
            return;
        }
        const base = await baseline(
            github,
            context,
            core,
            cfg.baseline,
            cloudMetrics,
            run.id,
            (m) => Object.keys(m.builds).length > 0
        );
        body = cloudTable(cur, base, run);
    }
    await upsertComment(github, context, core, prNumber, cfg.title, body);
}

module.exports = Object.assign(runComment, {
    aggregateMetrics,
    baseline,
    cloudMetrics,
    cloudTable,
    delta1,
    devBaseline,
    devMetrics,
    devParallelBlock,
    devTable,
    fmtDelta,
    shortJobLabel,
});
