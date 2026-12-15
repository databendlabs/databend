const labelsByType = new Map([
  ['rfc', 'pr-rfc'], ['feat', 'pr-feature'], ['fix', 'pr-bugfix'],
  ['refactor', 'pr-refactor'], ['ci', 'pr-build'], ['docs', 'pr-doc'], ['chore', 'pr-chore'],
]);

// An invalid title gets no labels, even on a backport branch.
function titleLabels(pr) {
  const match = /^([a-z]+)(?:\([a-z0-9-]+\))?:/.exec(pr.title);
  const label = match && labelsByType.get(match[1]);
  if (!label) return [];
  return pr.base.ref.startsWith('backport/') ? [label, 'pr-backport'] : [label];
}

module.exports = { titleLabels };
