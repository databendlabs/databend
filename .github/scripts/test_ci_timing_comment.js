// Run with: node --test .github/scripts/test_ci_timing_comment.js
const assert = require('node:assert/strict');
const { test } = require('node:test');
const timing = require('./ci_timing_comment');

const core = { info() {}, warning() {} };
const repo = { owner: 'databendlabs', repo: 'databend' };

function isoAfter(baseMs, offsetMin) {
    return new Date(baseMs + offsetMin * 60000).toISOString();
}

function mkJob(name, startMin, endMin, conclusion = 'success', extra = {}) {
    const t0 = Date.parse('2026-12-21T04:00:00Z');
    const id = Math.floor(Math.random() * 1e9);
    return {
        id,
        name,
        started_at: startMin === null ? null : isoAfter(t0, startMin),
        completed_at: endMin === null ? null : isoAfter(t0, endMin),
        conclusion,
        html_url: `https://github.com/databendlabs/databend/actions/runs/1/job/${id}`,
        ...extra,
    };
}

test('fmtDelta suppresses sub-1-minute jitter and highlights >= 1 min changes', () => {
    assert.equal(timing.fmtDelta(6.8, 6.8), '—');
    assert.equal(timing.fmtDelta(7.1, 6.8), '—');
    assert.equal(timing.fmtDelta(6.0, 6.9), '—');
    // 7.24 displays as 7.2 and 6.26 displays as 6.3 -> 0.9m displayed diff stays hidden.
    assert.equal(timing.fmtDelta(7.24, 6.26), '—');
    // 7.26 displays as 7.3 and 6.34 displays as 6.3 -> +1.0m displayed diff is shown.
    assert.equal(timing.fmtDelta(7.26, 6.34), '**+1.0 min**');
    assert.equal(timing.fmtDelta(16.5, 20.5), '**−4.0 min**');
    assert.equal(timing.fmtDelta(9.4, 6.3), '**+3.1 min** ⚠️');
});

test('devMetrics and devTable render parallel bottleneck, sharded test_unit, slowest links, and folded fast groups', async () => {
    const jobs = [
        mkJob('changes', 0.0, 0.4),
        mkJob('linux / info', 0.4, 0.5),
        mkJob('linux / check', 0.5, 6.4),
        mkJob('linux / build', 0.5, 7.3),
        mkJob('linux / test_unit (1)', 0.5, 16.1),
        mkJob('linux / test_unit (2)', 0.5, 13.2),
        mkJob('linux / sqllogic / cluster (query, 8c)', 7.6, 15.0),
        mkJob('linux / sqllogic / cluster (cluster, 4c)', 7.6, 13.2),
        mkJob('linux / sqllogic / standalone (base, 2c)', 7.6, 14.9),
        mkJob('linux / test_stateful_cluster', 7.6, 14.7),
        mkJob('linux / test_compat_fuse', 7.6, 11.5),
        mkJob('linux / test_private_tasks', 7.6, 11.3),
        mkJob('linux / test_logs', 7.6, 12.4),
        mkJob('linux / test_ee_standalone', 7.6, 9.4),
        mkJob('linux / test_fuzz_standalone', 7.6, 8.7),
    ];

    const cur = await timing.devMetrics({}, { repo }, core, { id: 1, conclusion: 'success' }, jobs, false);
    cur.breakdown = { crates: 0.9, query: 3.4, link: 0.1, hit: 99.6 };

    assert.equal(Math.round(cur.test_unit * 10) / 10, 15.6);
    assert.deepEqual(cur.test_unit_shards.map((x) => Math.round(x * 10) / 10), [15.6, 12.7]);
    assert.equal(cur.jobs, 9);
    assert.equal(Math.round(cur.downstream * 10) / 10, 7.7);

    const base = {
        total: 20.5,
        build: 6.8,
        check: 6.0,
        test_unit: 16.3,
        downstream: 12.9,
        groups: {
            'sqllogic cluster': { max: 11.7 },
            'sqllogic standalone': { max: 6.3 },
            stateful: { max: 6.8 },
            compat: { max: 8.1 },
            private_tasks: { max: 9.4 },
            'meta / logs / lineage / udf': { max: 4.9 },
            ee: { max: 1.9 },
            fuzz: { max: 1.1 },
        },
    };

    const md = timing.devTable(cur, base, {
        id: 50725444845,
        html_url: 'https://example.test/run/50725444845',
        conclusion: 'success',
        run_attempt: 1,
    });

    assert.match(md, /### ✅ \[run 50725444845\]\(https:\/\/example\.test\/run\/50725444845\) · \*\*16\.1 min\*\* vs main \*\*20\.5 min\*\* \(\*\*−4\.4 min\*\*\)/);
    assert.match(md, /Parallel: {2}test_unit 15\.6m {2}◄── bottleneck\n {11}build 6\.8m ──► tests 7\.7m {2}\(14\.5m\)/);
    assert.match(md, /\*\*test_unit\*\* \*\(2 shards: 15\.6m, 12\.7m\)\* \| 15\.6 min \| 16\.3 min \| — \|/);
    assert.match(md, /\*\*build\*\* \*\(crates 0\.9m · query 3\.4m · sccache 99\.6%\)\* \| 6\.8 min \| 6\.8 min \| — \|/);
    assert.ok(!md.includes('mac_check'), 'skipped mac_check should not appear');
    assert.match(md, /├ sqllogic cluster \*\(\[`query, 8c`\]\(/);
    assert.match(md, /├ compat \*\(\[`compat_fuse`\]\([^)]+\)\)\* \| 3\.9 min \| 8\.1 min \| \*\*−4\.2 min\*\* \|/);
    assert.match(md, /├ \[private_tasks\]\([^)]+\) \| 3\.7 min \| 9\.4 min \| \*\*−5\.7 min\*\* \|/);
    assert.match(md, /└ 3 fast groups \*\(3 jobs, all < 5m\)\* \| ≤ 4\.8 min \| ≤ 4\.9 min \| — \|/);
});

test('failed fast group is never folded into fast groups and marks failure clearly', async () => {
    const jobs = [
        mkJob('linux / build', 0.0, 6.5),
        mkJob('linux / test_unit', 0.0, 12.0),
        mkJob('linux / test_ee_standalone', 6.6, 8.2, 'failure'),
        mkJob('linux / test_fuzz_standalone', 6.6, 7.7),
        mkJob('linux / test_logs', 6.6, 9.0),
    ];
    const cur = await timing.devMetrics({}, { repo }, core, { id: 2, conclusion: 'failure' }, jobs, false);
    const md = timing.devTable(
        cur,
        {
            total: 15.0,
            build: 6.5,
            test_unit: 12.0,
            downstream: 3.0,
            groups: { ee: { max: 1.8 }, fuzz: { max: 1.1 }, 'meta / logs / lineage / udf': { max: 2.5 } },
        },
        { id: 2, html_url: 'https://example.test/run/2', conclusion: 'failure', run_attempt: 1 }
    );

    assert.match(md, /### ❌ \[run 2\]/);
    assert.match(md, /1 failed/);
    assert.match(md, /❌ \[`ee_standalone`\]/);
    assert.match(md, /└ 2 fast groups \*\(2 jobs, all < 5m\)\*/);
});

test('devBaseline ignores docs-only Main runs without build and aligns ci build time', async () => {
    const runsByWorkflow = {
        'main.yml': [{ id: 10 }, { id: 11 }], // 10 is docs-only (no build), 11 is full Main run
        'dev.yml': [{ id: 20 }],
    };
    const jobsByRun = {
        10: [mkJob('changes', 0.0, 0.4), mkJob('ready', 0.4, 0.5)],
        11: [
            mkJob('changes', 0.0, 0.5),
            mkJob('linux / build', 0.5, 28.0), // release profile on Main
            mkJob('linux / test_unit', 0.5, 16.8),
            mkJob('linux / test_private_tasks', 28.3, 37.7),
        ],
        20: [
            mkJob('changes', 0.0, 0.5),
            mkJob('linux / build', 0.5, 7.3), // ci profile on Dev (6.8m)
            mkJob('linux / test_unit', 0.5, 16.0),
        ],
    };
    const github = {
        rest: {
            actions: {
                listWorkflowRuns: async ({ workflow_id }) => ({ data: { workflow_runs: runsByWorkflow[workflow_id] || [] } }),
                listJobsForWorkflowRun: async () => {},
            },
        },
        paginate: async (_fn, { run_id }) => jobsByRun[run_id] || [],
    };

    const base = await timing.devBaseline(
        github,
        { repo },
        core,
        { baseline: 'main.yml', ciBuildBaseline: 'dev.yml' },
        999
    );

    // Docs-only run 10 (total 0.5m) must be excluded; build comes from ci profile (6.8m),
    // downstream (9.7m) and test_unit (16.3m) come from main run 11.
    assert.equal(Math.round(base.build * 10) / 10, 6.8);
    assert.equal(Math.round(base.test_unit * 10) / 10, 16.3);
    assert.equal(Math.round(base.downstream * 10) / 10, 9.7);
    // gate (0.5m) + max(6.8 + 9.7 = 16.5, 16.3) = 17.0m
    assert.equal(Math.round(base.total * 10) / 10, 17.0);
});

test('cancelled workflow runs leave existing timing comments untouched', async () => {
    let called = false;
    const github = {
        rest: { pulls: {}, repos: {}, issues: {}, actions: {} },
        paginate: async () => {
            called = true;
            return [];
        },
    };
    await timing({
        github,
        context: {
            repo,
            payload: {
                workflow_run: {
                    id: 123,
                    name: 'Dev',
                    event: 'pull_request',
                    conclusion: 'cancelled',
                    pull_requests: [{ number: 21544 }],
                },
            },
        },
        core,
    });
    assert.equal(called, false);
});
