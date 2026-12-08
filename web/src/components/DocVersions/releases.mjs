/** Release identity and navigation shared by the site and its release build. */
export const versionPattern = /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$/;
export const docsHome = '/docs/guides/';
export const manifestPath = '/docs-versions.json';
export const releaseMetaName = 'vigilo-docs-version';
// Shared by the static redirects and the picker for immutable release snapshots.
export const docsRedirects = [
  {from: '/docs/security', to: '/docs/architecture/security'},
  {from: '/docs/configuration/runtime-limits', to: '/docs/configuration/runtime-settings'},
  {from: '/docs/architecture/flow', to: '/docs/architecture/runtime'},
  {from: '/docs/architecture/failure-modes', to: '/docs/architecture/runtime/failure-modes'},
  {from: '/docs/architecture/response-evidence', to: '/docs/architecture/state/response-evidence'},
  {from: '/docs/architecture/performance-testing', to: '/docs/architecture/scaling/performance-testing'},
];

export function releaseLine(version) {
  const [major, minor] = version.split('.');
  return major === '0' ? `0.${minor}.x` : `${major}.x`;
}

export function releaseStatus(version, latest, archivedLines) {
  if (version === latest) return 'Latest';
  if (version.startsWith('0.') || archivedLines.includes(releaseLine(version))) return 'Archived';
  return undefined;
}

export function archiveBase(version) {
  if (!versionPattern.test(version)) throw new Error(`Invalid Vigilo release: ${version}`);
  return `/releases/${version}`;
}

export function releaseBase(version, latest) {
  return version === latest ? '' : archiveBase(version);
}

/** Docusaurus reads this override before painting a separate build. */
export function withReleaseTheme(href, theme) {
  if (theme !== 'light' && theme !== 'dark') return href;
  const fragmentIndex = href.indexOf('#');
  const path = fragmentIndex === -1 ? href : href.slice(0, fragmentIndex);
  const fragment = fragmentIndex === -1 ? '' : href.slice(fragmentIndex);
  return path + (path.includes('?') ? '&' : '?') + 'docusaurus-theme=' + theme + fragment;
}

export function compareVersions(left, right) {
  const a = left.split('.').map(BigInt);
  const b = right.split('.').map(BigInt);
  for (let index = 0; index < a.length; index++) {
    if (a[index] !== b[index]) return a[index] > b[index] ? 1 : -1;
  }
  return 0;
}

export function docsPath(pathname, baseUrl) {
  const path = path => path.replace(/\/+$/, '');
  return path(baseUrl) && pathname.startsWith(baseUrl)
    ? '/' + path(pathname.slice(baseUrl.length))
    : path(pathname);
}

export function destination(base, path, routes, fragment = '') {
  const canonical = docsRedirects.find(rule => rule.from === path)?.to ?? path;
  const target = routes.includes(canonical)
    ? canonical
    : docsRedirects.find(rule => rule.to === canonical && routes.includes(rule.from))?.from;
  return base + (target ? target + '/' + fragment : docsHome);
}
