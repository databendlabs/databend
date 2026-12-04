const assert = require('node:assert/strict');
const test = require('node:test');
const { titleLabels } = require('./check_pr_title.js');

test('semantic titles retain type and backport labels', () => {
  assert.deepEqual(titleLabels({ title: 'ci: update checks', base: { ref: 'main' } }), ['pr-build']);
  assert.deepEqual(titleLabels({ title: 'fix(query): handle empty input', base: { ref: 'backport/v1' } }), ['pr-bugfix', 'pr-backport']);
});

test('invalid titles do not qualify for a label, even on backports', () => {
  for (const title of ['invalid', 'unknown: typo', 'feat(SQL): invalid scope']) {
    assert.deepEqual(titleLabels({ title, base: { ref: 'backport/v1' } }), []);
  }
});
